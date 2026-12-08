use knight::{Error, Queue, Status, Submit, Task};
use serde_json::json;
fn request(id: &str) -> Submit {
    Submit {
        id: id.into(),
        queue: "rollouts".into(),
        payload: json!({"prompt":"hello"}),
        max_attempts: 2,
        retry_delay_ms: 10,
    }
}
#[test]
fn idempotency_checks_entire_request() {
    let mut q = Queue::open(":memory:").unwrap();
    let r = request("one");
    q.submit(r.clone(), 0).unwrap();
    q.claim("rollouts", "worker", 100, 0).unwrap();
    assert_eq!(q.submit(r.clone(), 50).unwrap().status, Status::Running);
    let mut changed = r;
    changed.payload = json!("different");
    assert!(matches!(q.submit(changed, 0), Err(Error::Conflict(_))));
}
#[test]
fn stale_completion_cannot_complete_reclaimed_task() {
    let mut q = Queue::open(":memory:").unwrap();
    q.submit(request("one"), 0).unwrap();
    q.claim("rollouts", "worker", 100, 0).unwrap();
    assert!(q.claim("rollouts", "worker", 100, 100).unwrap().is_none());
    let current = q.claim("rollouts", "worker", 100, 110).unwrap().unwrap();
    assert_eq!(current.lease.unwrap().generation, 2);
    assert!(matches!(
        q.update("one", 111, |t| t.complete("worker", 1, json!(true), 111)),
        Err(Error::Conflict(_))
    ));
    q.update("one", 111, |t| t.complete("worker", 2, json!(true), 111))
        .unwrap();
    assert_eq!(q.get("one", 112).unwrap().result, Some(json!(true)));
}
#[test]
fn expired_renewal_is_rejected_and_persisted() {
    let mut q = Queue::open(":memory:").unwrap();
    q.submit(request("one"), 0).unwrap();
    q.claim("rollouts", "worker", 100, 0).unwrap();
    assert!(
        q.update("one", 100, |t| t.renew("worker", 1, 100, 100))
            .is_err()
    );
    assert_eq!(q.get("one", 100).unwrap().status, Status::Ready);
}
#[test]
fn retries_are_bounded_and_cancel_revokes_lease() {
    let mut t = Task::new(request("one"), 0).unwrap();
    t.claim("worker", 100, 0).unwrap();
    t.fail("worker", 1, "failure".into(), 1).unwrap();
    assert!(t.claim("worker", 100, 10).is_err());
    t.claim("worker", 100, 11).unwrap();
    t.expire(111);
    assert_eq!(t.status, Status::Failed);
    let mut t = Task::new(request("two"), 0).unwrap();
    t.claim("worker", 100, 0).unwrap();
    t.cancel().unwrap();
    t.cancel().unwrap();
    assert!(t.complete("worker", 1, json!(true), 1).is_err());
}
#[test]
fn renewal_extends_lease_and_wrong_worker_cannot_ack() {
    let mut t = Task::new(request("one"), 0).unwrap();
    t.claim("worker", 100, 0).unwrap();
    t.renew("worker", 1, 100, 90).unwrap();
    t.expire(100);
    assert_eq!(t.status, Status::Running);
    assert!(t.complete("other", 1, json!(true), 101).is_err());
    t.complete("worker", 1, json!(true), 101).unwrap();
}
#[test]
fn queues_are_isolated() {
    let mut q = Queue::open(":memory:").unwrap();
    q.submit(request("one"), 0).unwrap();
    assert!(q.claim("training", "worker", 100, 0).unwrap().is_none());
    assert!(q.claim("rollouts", "worker", 100, 0).unwrap().is_some());
    assert!(q.claim("rollouts", "worker2", 100, 0).unwrap().is_none());
}
#[test]
fn restart_preserves_lease_generation_and_result() {
    let path = std::env::temp_dir().join(format!(
        "knight-test-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let path = path.to_str().unwrap();
    {
        let mut q = Queue::open(path).unwrap();
        q.submit(request("one"), 0).unwrap();
        q.claim("rollouts", "worker", 100, 0).unwrap();
    }
    {
        let mut q = Queue::open(path).unwrap();
        assert!(q.claim("rollouts", "worker2", 100, 99).unwrap().is_none());
        assert!(q.claim("rollouts", "worker2", 100, 100).unwrap().is_none());
        let t = q.claim("rollouts", "worker2", 100, 110).unwrap().unwrap();
        assert_eq!(t.attempts, 2);
        q.update("one", 111, |t| {
            t.complete("worker2", 2, json!({"artifact":"result.json"}), 111)
        })
        .unwrap();
    }
    assert_eq!(
        Queue::open(path).unwrap().get("one", 500).unwrap().status,
        Status::Completed
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn separate_connections_cannot_claim_the_same_attempt() {
    let path = std::env::temp_dir().join(format!(
        "knight-race-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let path = path.to_str().unwrap().to_owned();
    Queue::open(&path)
        .unwrap()
        .submit(request("one"), 0)
        .unwrap();
    let a = Queue::open(&path).unwrap();
    let b = Queue::open(&path).unwrap();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let joins: Vec<_> = [a, b]
        .into_iter()
        .enumerate()
        .map(|(i, mut q)| {
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                q.claim("rollouts", &format!("worker-{i}"), 100, 0)
                    .unwrap()
                    .is_some()
            })
        })
        .collect();
    let count = joins
        .into_iter()
        .map(|j| usize::from(j.join().unwrap()))
        .sum::<usize>();
    assert_eq!(count, 1);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn delayed_expiry_observation_does_not_reset_retry_backoff() {
    let mut q = Queue::open(":memory:").unwrap();
    q.submit(request("one"), 0).unwrap();
    q.claim("rollouts", "worker", 100, 0).unwrap();
    assert_eq!(
        q.claim("rollouts", "worker2", 100, 1000)
            .unwrap()
            .unwrap()
            .attempts,
        2
    );
}

#[test]
fn malformed_limits_are_rejected_without_mutating_task() {
    let mut r = request("one");
    r.max_attempts = 0;
    assert!(Task::new(r, 0).is_err());
    let mut t = Task::new(request("one"), 0).unwrap();
    assert!(t.claim("worker", 0, 0).is_err());
    assert_eq!(t.status, Status::Ready);
    assert_eq!(t.attempts, 0);
}

#[test]
fn lost_completion_response_can_be_reconciled_without_overwriting_result() {
    let mut q = Queue::open(":memory:").unwrap();
    q.submit(request("one"), 0).unwrap();
    q.claim("rollouts", "worker", 100, 0).unwrap();
    q.update("one", 1, |t| t.complete("worker", 1, json!("original"), 1))
        .unwrap();
    assert!(
        q.update("one", 2, |t| t.complete("worker", 1, json!("different"), 2))
            .is_err()
    );
    assert_eq!(q.get("one", 3).unwrap().result, Some(json!("original")));
    assert!(q.claim("rollouts", "worker", 100, 3).unwrap().is_none());
}

#[test]
fn backward_clock_cannot_shorten_or_resurrect_a_lease() {
    let mut t = Task::new(request("one"), 100).unwrap();
    t.claim("worker", 100, 100).unwrap();
    t.renew("worker", 1, 100, 150).unwrap();
    assert!(t.complete("worker", 1, json!(true), 149).is_err());
    t.renew("worker", 1, 1, 160).unwrap();
    assert_eq!(t.lease.as_ref().unwrap().expires_at_ms, 250);
    t.expire(250);
    assert!(t.complete("worker", 1, json!(true), 200).is_err());
    assert!(t.claim("worker", 100, 249).is_err());
    t.claim("worker", 100, 260).unwrap();
    assert_eq!(t.attempts, 2);
}

#[test]
fn payload_results_and_failure_messages_are_bounded() {
    let mut r = request("one");
    r.payload = json!("x".repeat(knight::MAX_VALUE_BYTES));
    assert!(Task::new(r, 0).is_err());
    let mut t = Task::new(request("one"), 0).unwrap();
    t.claim("worker", 100, 0).unwrap();
    assert!(
        t.complete("worker", 1, json!("x".repeat(knight::MAX_VALUE_BYTES)), 1)
            .is_err()
    );
    assert!(t.fail("worker", 1, "x".repeat(16385), 1).is_err());
    assert_eq!(t.status, Status::Running);
    assert_eq!(t.observed_at_ms, 0);
}

#[test]
fn failed_mutation_rolls_back_but_expiry_remains_durable() {
    let mut q = Queue::open(":memory:").unwrap();
    q.submit(request("one"), 0).unwrap();
    q.claim("rollouts", "worker", 100, 0).unwrap();
    assert!(
        q.update("one", 100, |t| {
            t.status = Status::Completed;
            Err(Error::Invalid("bad command".into()))
        })
        .is_err()
    );
    let t = q.get("one", 100).unwrap();
    assert_eq!(t.status, Status::Ready);
    assert_eq!(t.last_error.as_deref(), Some("lease expired"));
}

#[test]
fn deadline_overflow_rejects_claim_without_consuming_attempt() {
    let mut t = Task::new(request("one"), i64::MAX - 10).unwrap();
    assert!(t.claim("worker", 100, i64::MAX - 10).is_err());
    assert_eq!(t.attempts, 0);
    assert_eq!(t.status, Status::Ready);
}

#[test]
fn retry_backoff_doubles_even_from_one_millisecond_and_caps_at_one_day() {
    let mut r = request("one");
    r.retry_delay_ms = 1;
    r.max_attempts = 40;
    let mut t = Task::new(r, 0).unwrap();
    let mut now = 0;
    for attempt in 1..40 {
        t.claim("worker", 100, now).unwrap();
        t.fail("worker", attempt, "failure".into(), now).unwrap();
        let expected = (1_i64 << (attempt - 1).min(31)).min(86_400_000);
        assert_eq!(t.available_at_ms - now, expected);
        assert!(t.claim("worker", 100, t.available_at_ms - 1).is_err());
        now = t.available_at_ms;
    }
}

#[test]
fn bounded_expiry_batches_eventually_recover_a_large_backlog() {
    let mut q = Queue::open(":memory:").unwrap();
    for i in 0..70 {
        let mut r = request(&format!("task-{i:03}"));
        r.retry_delay_ms = 0;
        q.submit(r, 0).unwrap();
        q.claim("rollouts", "old", 10, 0).unwrap().unwrap();
    }
    let mut recovered = std::collections::BTreeSet::new();
    for _ in 0..70 {
        let t = q.claim("rollouts", "new", 1000, 10).unwrap().unwrap();
        assert_eq!(t.attempts, 2);
        assert!(recovered.insert(t.request.id));
    }
    assert_eq!(recovered.len(), 70);
    assert!(q.claim("rollouts", "new", 1000, 10).unwrap().is_none());
}
