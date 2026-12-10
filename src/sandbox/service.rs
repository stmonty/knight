use super::{
    Error,
    model::*,
    runtime::{Runtime, RuntimeResult},
    store::{Result, Store, now},
};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{sync::watch, task::JoinSet};

pub type Shared = Arc<Mutex<Store>>;
enum Done {
    Start(String, RuntimeResult<String>),
    Delete(String, RuntimeResult<()>),
    Exec(String, RuntimeResult<Output>),
}

/// Only one lifecycle worker can create/remove a particular runtime. Command workers
/// run independently so closing a sandbox can interrupt a blocked foreground step.
pub async fn serve(
    store: Shared,
    runtime: Arc<dyn Runtime>,
    capacity: usize,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let retention_ms = std::env::var("KNIGHT_OUTPUT_RETENTION_SECS")
        .ok()
        .map(|s| {
            let seconds = s
                .parse::<u32>()
                .map_err(|_| "KNIGHT_OUTPUT_RETENTION_SECS requires a positive integer")?;
            if seconds == 0 {
                return Err("KNIGHT_OUTPUT_RETENTION_SECS must be positive");
            }
            Ok(i64::from(seconds) * 1000)
        })
        .transpose()
        .map_err(|e| Error::Invalid(e.into()))?;
    let mut next_prune = Instant::now();
    let mut jobs = JoinSet::new();
    let mut lifecycle = HashSet::new();
    let mut retry = HashMap::new();
    let mut active = 0;
    let wake = store
        .lock()
        .map_err(|_| Error::Internal("store poisoned".into()))?
        .work_available
        .clone();
    loop {
        let stopping = *stop.borrow();
        if stopping && jobs.is_empty() {
            return Ok(());
        }
        let sleep_for = {
            let mut db = store
                .lock()
                .map_err(|_| Error::Internal("store poisoned".into()))?;
            if let Some(age) = retention_ms
                && Instant::now() >= next_prune
            {
                let count = db.prune_outputs(now() - age)?;
                next_prune =
                    Instant::now() + Duration::from_secs(if count == 128 { 1 } else { 60 });
            }
            for s in db.lifecycle()? {
                if (stopping && s.state != State::Closing)
                    || retry.get(&s.id).is_some_and(|due| Instant::now() < *due)
                    || !lifecycle.insert(s.id.clone())
                {
                    continue;
                }
                retry.remove(&s.id);
                let rt = runtime.clone();
                jobs.spawn_blocking(move || match s.state {
                    State::Closing => Done::Delete(s.id.clone(), rt.delete(&s)),
                    _ => Done::Start(s.id.clone(), rt.ensure_running(&s)),
                });
            }
            if !stopping && active < capacity {
                for (s, op) in db.claim(capacity - active)? {
                    let rt = runtime.clone();
                    active += 1;
                    jobs.spawn_blocking(move || Done::Exec(op.id, rt.execute(&s, &op.spec)));
                }
            }
            // Expiry uses wall time across restarts. Periodically recheck the clock
            // even when a long-lived attempt is idle.
            let expiry = db
                .next_expiry()?
                .map(|ms| Duration::from_millis(ms.saturating_sub(now()).max(0) as u64));
            let retry_due = retry
                .values()
                .min()
                .map(|t: &Instant| t.saturating_duration_since(Instant::now()));
            expiry
                .into_iter()
                .chain(retry_due)
                .min()
                .unwrap_or(Duration::MAX)
                .min(Duration::from_secs(1))
        };
        let done = tokio::select! {
            _ = stop.changed(), if !stopping => continue,
            _ = wake.notified() => continue,
            _ = tokio::time::sleep(sleep_for) => continue,
            Some(done) = jobs.join_next(), if !jobs.is_empty() => done.map_err(|e|Error::Internal(e.to_string()))?,
        };
        let mut db = store
            .lock()
            .map_err(|_| Error::Internal("store poisoned".into()))?;
        match done {
            Done::Start(id, outcome) => {
                lifecycle.remove(&id);
                db.started(&id, outcome)?;
            }
            Done::Delete(id, outcome) => {
                lifecycle.remove(&id);
                match outcome {
                    Ok(()) => {
                        retry.remove(&id);
                        db.deleted(&id)?;
                    }
                    Err(e) => {
                        eprintln!("cleanup {id}: {e}");
                        retry.insert(id, Instant::now() + Duration::from_secs(1));
                    }
                }
            }
            Done::Exec(id, outcome) => {
                active -= 1;
                db.finish(&id, outcome)?;
            }
        }
    }
}
