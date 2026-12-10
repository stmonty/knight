//! A daemon holds the exclusive database lock. Runtime calls never hold this mutex.
use super::{
    Error,
    model::*,
    runtime::{RuntimeErrorKind, RuntimeResult},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::de::DeserializeOwned;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Notify, watch};

pub use super::Result;
pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before epoch")
        .as_millis() as i64
}

pub struct Store {
    db: Connection,
    capacity: usize,
    pub(super) slot_released: watch::Sender<()>,
    pub(super) work_available: Arc<Notify>,
    // Only transient records acquire a sender. A commit drops it to wake every
    // current reader, including one between releasing the lock and awaiting.
    readers: HashMap<String, watch::Sender<()>>,
}

fn err(e: impl std::fmt::Display) -> Error {
    Error::Internal(e.to_string())
}

fn read<T: DeserializeOwned>(
    db: &Connection,
    sql: &str,
    args: impl rusqlite::Params,
) -> Result<Option<T>> {
    let json: Option<String> = db
        .query_row(sql, args, |r| r.get(0))
        .optional()
        .map_err(err)?;
    json.map(|s| serde_json::from_str(&s).map_err(err))
        .transpose()
}
fn list<T: DeserializeOwned>(
    db: &Connection,
    sql: &str,
    args: impl rusqlite::Params,
) -> Result<Vec<T>> {
    let mut stmt = db.prepare(sql).map_err(err)?;
    stmt.query_map(args, |r| r.get::<_, String>(0))
        .map_err(err)?
        .map(|row| serde_json::from_str(&row.map_err(err)?).map_err(err))
        .collect()
}
fn load_sandbox(db: &Connection, id: &str) -> Result<Sandbox> {
    read(db, "SELECT body FROM rollout_boxes WHERE id=?", [id])?.ok_or(Error::NotFound)
}
fn save_box(db: &Connection, s: &Sandbox) -> Result<()> {
    db.execute(
        "UPDATE rollout_boxes SET body=? WHERE id=?",
        params![serde_json::to_string(s).map_err(err)?, s.id],
    )
    .map_err(err)?;
    Ok(())
}
fn save_step(db: &Connection, op: &Operation) -> Result<()> {
    db.execute(
        "UPDATE rollout_steps SET body=? WHERE id=?",
        params![serde_json::to_string(op).map_err(err)?, op.id],
    )
    .map_err(err)?;
    Ok(())
}
enum Retirement {
    TrainerClosed,
    TtlExpired,
    BootFailed,
    DaemonRestarted,
    Execution(RuntimeErrorKind),
}

fn retire(
    db: &Connection,
    s: &mut Sandbox,
    reason: Option<String>,
    cause: Retirement,
) -> Result<()> {
    if matches!(s.state, State::Closing | State::Closed) {
        return Ok(());
    }
    let (code, origin, infrastructure_failure) = match cause {
        Retirement::TrainerClosed => ("trainer_closed", None, false),
        Retirement::TtlExpired => ("ttl_expired", None, false),
        Retirement::BootFailed => ("boot_failed", None, true),
        Retirement::DaemonRestarted => ("daemon_restarted", None, true),
        Retirement::Execution(RuntimeErrorKind::Failure) => ("runtime_error", None, true),
        Retirement::Execution(RuntimeErrorKind::GuestDeadline) => {
            ("deadline_exceeded", Some(DeadlineOrigin::Guest), false)
        }
        Retirement::Execution(RuntimeErrorKind::HostDeadline) => {
            ("deadline_exceeded", Some(DeadlineOrigin::Host), false)
        }
    };
    s.deadline_origin = origin;
    s.state = State::Closing;
    s.reason_code = Some(code.into());
    if reason.is_some() {
        s.error = reason;
    }
    s.verdict = infrastructure_failure.then(|| Verdict {
        outcome: GradeOutcome::InfrastructureFailure,
        source: VerdictSource::Runtime,
        reason: Some(code.into()),
    });
    save_box(db, s)?;
    db.execute("UPDATE rollout_steps SET body=json_set(body,'$.state',CASE WHEN state='running' THEN 'unknown' ELSE 'cancelled' END,
            '$.error',?,'$.finished_at_ms',?,'$.reason_code',?,'$.deadline_origin',json(?),'$.verdict',json(?))
        WHERE sandbox_id=? AND state IN ('pending','running')",
        params![s.error.as_deref().unwrap_or("sandbox closed by trainer"), now(), code, serde_json::to_string(&origin).map_err(err)?,
            serde_json::to_string(&s.verdict).map_err(err)?, s.id]).map_err(err)?;
    Ok(())
}

impl Store {
    pub fn open(path: &str, capacity: usize) -> Result<Self> {
        let db = Connection::open(path).map_err(err)?;
        db.busy_timeout(std::time::Duration::from_secs(5))
            .map_err(err)?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS rollout_cancelled_attempts (attempt TEXT PRIMARY KEY, spec TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS rollout_boxes (
            id TEXT PRIMARY KEY, attempt TEXT NOT NULL UNIQUE, body TEXT NOT NULL,
            state TEXT AS (json_extract(body,'$.state')), expiry INTEGER AS (json_extract(body,'$.expires_at_ms')));
        CREATE INDEX IF NOT EXISTS rollout_box_work ON rollout_boxes(state,expiry);
        CREATE TABLE IF NOT EXISTS rollout_steps (
            id TEXT PRIMARY KEY, sandbox_id TEXT NOT NULL, step TEXT NOT NULL, body TEXT NOT NULL,
            state TEXT AS (json_extract(body,'$.state')), UNIQUE(sandbox_id,step));
        CREATE UNIQUE INDEX IF NOT EXISTS rollout_one_step ON rollout_steps(sandbox_id) WHERE state IN ('pending','running');
        CREATE INDEX IF NOT EXISTS rollout_output_age ON rollout_steps(
            coalesce(json_extract(body,'$.finished_at_ms'), json_extract(body,'$.retain_from_ms')))
            WHERE state='exited' AND json_extract(body,'$.output_expired') IS NULL;
        CREATE INDEX IF NOT EXISTS rollout_step_work ON rollout_steps(state);
        CREATE INDEX IF NOT EXISTS rollout_step_history ON rollout_steps(sandbox_id);").map_err(err)?;
        // Legacy results have no completion timestamp. Start their retention clock on upgrade.
        db.execute("UPDATE rollout_steps SET body=json_set(body,'$.retain_from_ms',?)
            WHERE state='exited' AND json_extract(body,'$.output_expired') IS NULL AND
            coalesce(json_extract(body,'$.finished_at_ms'),json_extract(body,'$.retain_from_ms')) IS NULL",
            [now()]).map_err(err)?;
        Ok(Self {
            db,
            capacity,
            slot_released: watch::Sender::default(),
            work_available: Arc::new(Notify::new()),
            readers: HashMap::new(),
        })
    }
    pub(super) fn subscribe(&mut self, sandbox_id: &str) -> watch::Receiver<()> {
        self.readers
            .entry(sandbox_id.to_owned())
            .or_default()
            .subscribe()
    }
    pub(super) fn next_expiry(&self) -> Result<Option<i64>> {
        self.db
            .query_row(
                "SELECT min(expiry) FROM rollout_boxes WHERE state IN ('pending','ready')",
                [],
                |r| r.get(0),
            )
            .map_err(err)
    }
    fn id(&self) -> Result<String> {
        self.db
            .query_row("SELECT lower(hex(randomblob(16)))", [], |r| r.get(0))
            .map_err(err)
    }
    pub fn existing(&mut self, spec: &Create) -> Result<Option<Sandbox>> {
        spec.validate()?;
        if self
            .db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM rollout_cancelled_attempts WHERE attempt=?)",
                [&spec.attempt_id],
                |row| row.get::<_, bool>(0),
            )
            .map_err(err)?
        {
            return Err(Error::Conflict(
                "attempt was cancelled before admission".into(),
            ));
        }
        let old: Option<Sandbox> = read(
            &self.db,
            "SELECT body FROM rollout_boxes WHERE attempt=?",
            [&spec.attempt_id],
        )?;
        if old.as_ref().is_some_and(|s| &s.spec != spec) {
            return Err(Error::Conflict(
                "attempt_id already has a different specification".into(),
            ));
        }
        old.map(|s| self.expire(s)).transpose()
    }
    pub fn by_attempt(&mut self, attempt: &str) -> Result<Sandbox> {
        let s = read(
            &self.db,
            "SELECT body FROM rollout_boxes WHERE attempt=?",
            [attempt],
        )?
        .ok_or(Error::NotFound)?;
        self.expire(s)
    }

    pub fn cancel_attempt(&mut self, spec: &Create) -> Result<Option<Sandbox>> {
        spec.validate()?;
        if let Some(s) = read::<Sandbox>(
            &self.db,
            "SELECT body FROM rollout_boxes WHERE attempt=?",
            [&spec.attempt_id],
        )? {
            if s.spec != *spec {
                return Err(Error::Conflict("attempt specification differs".into()));
            }
            return self.close(&s.id, None).map(Some);
        }
        let saved: Option<Create> = read(
            &self.db,
            "SELECT spec FROM rollout_cancelled_attempts WHERE attempt=?",
            [&spec.attempt_id],
        )?;
        if saved.as_ref().is_some_and(|s| s != spec) {
            return Err(Error::Conflict("attempt specification differs".into()));
        }
        self.db
            .execute(
                "INSERT OR IGNORE INTO rollout_cancelled_attempts VALUES(?,?)",
                params![spec.attempt_id, serde_json::to_string(spec).map_err(err)?],
            )
            .map_err(err)?;
        Ok(None)
    }

    pub fn prune_outputs(&self, cutoff: i64) -> Result<usize> {
        self.db.execute("UPDATE rollout_steps SET body=json_set(
            json_remove(body,'$.stdout','$.stderr'),'$.output_expired',json('true'))
            WHERE rowid IN (SELECT rowid FROM rollout_steps WHERE state='exited'
            AND json_extract(body,'$.output_expired') IS NULL AND
            coalesce(json_extract(body,'$.finished_at_ms'),json_extract(body,'$.retain_from_ms')) <= ?
            LIMIT 128)", [cutoff]).map_err(err)
    }

    pub fn capacity(&self) -> Result<Capacity> {
        let (pending, ready, closing): (usize, usize, usize) = self
            .db
            .query_row(
                "SELECT count(*) FILTER (WHERE state='pending'),
                    count(*) FILTER (WHERE state='ready'),
                    count(*) FILTER (WHERE state='closing')
             FROM rollout_boxes WHERE state IN ('pending','ready','closing')",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(err)?;
        Ok(Capacity {
            limit: self.capacity,
            pending,
            ready,
            closing,
            available: self.capacity.saturating_sub(pending + ready + closing),
        })
    }
    pub fn create(&mut self, spec: Create, runtime: Template) -> Result<Sandbox> {
        if let Some(s) = self.existing(&spec)? {
            return Ok(s);
        }
        if self.capacity()?.available == 0 {
            return Err(Error::Capacity("all sandbox slots are occupied".into()));
        }
        let admitted = now();
        let s = Sandbox {
            id: self.id()?,
            admitted_at_ms: Some(admitted),
            ready_at_ms: None,
            reason_code: None,
            deadline_origin: None,
            verdict: None,
            expires_at_ms: admitted + i64::from(spec.ttl) * 1000,
            incarnation: None,
            spec,
            runtime,
            state: State::Pending,
            error: None,
        };
        self.db
            .execute(
                "INSERT INTO rollout_boxes(id,attempt,body) VALUES(?,?,?)",
                params![
                    s.id,
                    s.spec.attempt_id,
                    serde_json::to_string(&s).map_err(err)?
                ],
            )
            .map_err(err)?;
        self.work_available.notify_one();
        Ok(s)
    }
    pub fn sandbox(&self, id: &str) -> Result<Sandbox> {
        load_sandbox(&self.db, id)
    }
    fn expire(&mut self, s: Sandbox) -> Result<Sandbox> {
        if matches!(s.state, State::Ready | State::Pending) && s.expires_at_ms <= now() {
            return self.retire_box(
                &s.id,
                Some("sandbox TTL expired".into()),
                Retirement::TtlExpired,
            );
        }
        Ok(s)
    }
    pub fn inspect(&mut self, id: &str) -> Result<Sandbox> {
        let s = self.sandbox(id)?;
        self.expire(s)
    }
    pub fn operation(&self, id: &str) -> Result<Operation> {
        let op: Operation = read(&self.db, "SELECT body FROM rollout_steps WHERE id=?", [id])?
            .ok_or(Error::NotFound)?;
        if op.expired {
            return Err(Error::Gone("operation output expired".into()));
        }
        Ok(op)
    }
    pub fn verdict(&self, id: &str) -> Result<Option<Verdict>> {
        read(
            &self.db,
            "SELECT coalesce(json_extract(body,'$.verdict'),'null') FROM rollout_steps WHERE id=?",
            [id],
        )?
        .ok_or(Error::NotFound)
    }

    pub fn record_verdict(&self, id: &str, grade: Grade) -> Result<Verdict> {
        if grade.reason.as_ref().is_some_and(|text| text.len() > 1024) {
            return Err(Error::Invalid("verdict reason exceeds 1024 bytes".into()));
        }
        let verdict = Verdict {
            outcome: grade.outcome,
            source: VerdictSource::Trainer,
            reason: grade.reason,
        };
        // Only update the verdict. An old or pruned record must keep its original
        // execution metadata, including an absent output payload.
        let changed = self
            .db
            .execute(
                "UPDATE rollout_steps SET body=json_set(body,'$.verdict',json(?))
             WHERE id=? AND state='exited' AND json_extract(body,'$.spec.file') IS NULL
             AND json_extract(body,'$.verdict') IS NULL",
                params![serde_json::to_string(&verdict).map_err(err)?, id],
            )
            .map_err(err)?;
        if changed == 0 {
            match self.verdict(id)? {
                Some(saved) if saved == verdict => return Ok(saved),
                Some(_) => {
                    return Err(Error::Conflict(
                        "operation already has a different verdict".into(),
                    ));
                }
                None => {
                    return Err(Error::Conflict(
                        "only an exited command can receive a grade".into(),
                    ));
                }
            }
        }
        Ok(verdict)
    }
    pub fn history(&self, id: &str, after: Option<&str>, limit: usize) -> Result<StepHistory> {
        if !(1..=100).contains(&limit) {
            return Err(Error::Invalid("limit must be 1..100".into()));
        }
        self.sandbox(id)?;
        // The public cursor is a stable operation ID. Resolve its current rowid
        // within this sandbox to resume in insertion order.
        let start: i64 = match after {
            Some(cursor) => self
                .db
                .query_row(
                    "SELECT rowid FROM rollout_steps WHERE sandbox_id=? AND id=?",
                    params![id, cursor],
                    |row| row.get(0),
                )
                .optional()
                .map_err(err)?
                .ok_or_else(|| Error::Invalid("unknown history cursor for sandbox".into()))?,
            None => 0,
        };
        let mut steps: Vec<StepSummary> = list(
            &self.db,
            "SELECT json_object('id',id,'step_id',step,'state',state,'verdict',json_extract(body,'$.verdict'))
             FROM rollout_steps WHERE sandbox_id=? AND rowid>? ORDER BY rowid LIMIT ?",
            params![id, start, limit + 1],
        )?;
        let next_after = if steps.len() > limit {
            steps.truncate(limit);
            steps.last().map(|op| op.id.clone())
        } else {
            None
        };
        Ok(StepHistory { steps, next_after })
    }
    pub fn execute(&self, id: &str, spec: Execute) -> Result<Operation> {
        spec.validate()?;
        if let Some(old) = read::<Operation>(
            &self.db,
            "SELECT body FROM rollout_steps WHERE sandbox_id=? AND step=?",
            params![id, spec.step_id],
        )? {
            return if old.spec == spec {
                if old.expired {
                    return Err(Error::Gone("operation output expired".into()));
                }
                Ok(old)
            } else {
                Err(Error::Conflict(
                    "step_id already has a different specification".into(),
                ))
            };
        }
        let s = self.sandbox(id)?;
        if s.state != State::Ready || s.expires_at_ms <= now() {
            return Err(Error::Conflict("sandbox is not ready".into()));
        }
        let busy:bool = self.db.query_row("SELECT EXISTS(SELECT 1 FROM rollout_steps WHERE sandbox_id=? AND state IN ('pending','running'))",[id],|r|r.get(0)).map_err(err)?;
        if busy {
            return Err(Error::Conflict("a step is already active".into()));
        }
        let op = Operation {
            id: self.id()?,
            sandbox_id: id.into(),
            spec,
            state: StepState::Pending,
            submitted_at_ms: Some(now()),
            started_at_ms: None,
            finished_at_ms: None,
            reason_code: None,
            deadline_origin: None,
            verdict: None,
            expired: false,
            output: None,
            error: None,
        };
        self.db
            .execute(
                "INSERT INTO rollout_steps(id,sandbox_id,step,body) VALUES(?,?,?,?)",
                params![
                    op.id,
                    id,
                    op.spec.step_id,
                    serde_json::to_string(&op).map_err(err)?
                ],
            )
            .map_err(err)?;
        self.work_available.notify_one();
        Ok(op)
    }
    pub fn close(&mut self, id: &str, reason: Option<String>) -> Result<Sandbox> {
        self.retire_box(id, reason, Retirement::TrainerClosed)
    }
    fn retire_box(
        &mut self,
        id: &str,
        reason: Option<String>,
        cause: Retirement,
    ) -> Result<Sandbox> {
        let mut s = self.sandbox(id)?;
        let tx = self.db.transaction().map_err(err)?;
        retire(&tx, &mut s, reason, cause)?;
        tx.commit().map_err(err)?;
        self.readers.remove(id);
        self.work_available.notify_one();
        Ok(s)
    }
    pub fn recover(&mut self) -> Result<()> {
        let tx = self.db.transaction().map_err(err)?;
        for mut s in list::<Sandbox>(
            &tx,
            "SELECT b.body FROM rollout_steps o JOIN rollout_boxes b ON b.id=o.sandbox_id WHERE o.state='running'",
            [],
        )? {
            retire(
                &tx,
                &mut s,
                Some("daemon restarted during execution".into()),
                Retirement::DaemonRestarted,
            )?;
        }
        tx.execute(
            "UPDATE rollout_boxes SET body=json_set(body,'$.state','pending') WHERE state='ready'",
            [],
        )
        .map_err(err)?;
        tx.commit().map_err(err)
    }
    pub fn lifecycle(&mut self) -> Result<Vec<Sandbox>> {
        let expired = list::<Sandbox>(
            &self.db,
            "SELECT body FROM rollout_boxes WHERE state IN ('pending','ready') AND expiry<=?",
            [now()],
        )?;
        for s in expired {
            self.retire_box(
                &s.id,
                Some("sandbox TTL expired".into()),
                Retirement::TtlExpired,
            )?;
        }
        list(
            &self.db,
            "SELECT body FROM rollout_boxes WHERE state IN ('pending','closing')",
            [],
        )
    }
    pub fn started(&mut self, id: &str, outcome: RuntimeResult<String>) -> Result<()> {
        let mut s = self.inspect(id)?;
        if s.state != State::Pending {
            return Ok(());
        }
        match outcome {
            Err(e) => {
                self.retire_box(id, Some(e.to_string()), Retirement::BootFailed)?;
                return Ok(());
            }
            Ok(token) => s.incarnation = Some(token),
        }
        s.state = State::Ready;
        s.ready_at_ms.get_or_insert_with(now);
        save_box(&self.db, &s)?;
        self.readers.remove(id);
        Ok(())
    }
    pub fn deleted(&mut self, id: &str) -> Result<()> {
        let mut s = self.sandbox(id)?;
        s.state = State::Closed;
        save_box(&self.db, &s)?;
        self.slot_released.send_replace(());
        self.readers.remove(id);
        Ok(())
    }
    pub fn claim(&mut self, limit: usize) -> Result<Vec<(Sandbox, Operation)>> {
        let tx = self.db.transaction().map_err(err)?;
        let pending = list::<Operation>(
            &tx,
            "SELECT o.body FROM rollout_steps o JOIN rollout_boxes b ON b.id=o.sandbox_id
            WHERE o.state='pending' AND b.state='ready' AND b.expiry>? ORDER BY o.rowid LIMIT ?",
            params![now(), limit],
        )?;
        let mut work = Vec::new();
        for mut op in pending {
            let s = load_sandbox(&tx, &op.sandbox_id)?;
            op.state = StepState::Running;
            op.started_at_ms = Some(now());
            save_step(&tx, &op)?;
            work.push((s, op));
        }
        tx.commit().map_err(err)?;
        Ok(work)
    }
    pub fn finish(&mut self, id: &str, result: RuntimeResult<Output>) -> Result<()> {
        let mut op = self.operation(id)?;
        if op.state != StepState::Running || self.inspect(&op.sandbox_id)?.state != State::Ready {
            return Ok(());
        }
        match result {
            Ok(output) => {
                op.state = StepState::Exited;
                op.reason_code = Some(
                    if output.exit_code == 0 {
                        "success"
                    } else {
                        "nonzero_exit"
                    }
                    .into(),
                );
                op.finished_at_ms = Some(now());
                op.output = Some(output);
                save_step(&self.db, &op)?;
                self.readers.remove(&op.sandbox_id);
                Ok(())
            }
            Err(e) => self
                .retire_box(
                    &op.sandbox_id,
                    Some(e.to_string()),
                    Retirement::Execution(e.kind),
                )
                .map(|_| ()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ready(db: &mut Store) -> Sandbox {
        let spec = Create {
            attempt_id: "sample".into(),
            template: "test-v1".into(),
            ttl: 60,
        };
        let s = db
            .create(
                spec,
                Template::Docker {
                    image: "fixture".into(),
                },
            )
            .unwrap();
        db.started(&s.id, Ok("first-boot".into())).unwrap();
        db.inspect(&s.id).unwrap()
    }

    fn step() -> Execute {
        Execute {
            step_id: "first".into(),
            argv: vec!["echo".into(), "action".into()],
            file: None,
            timeout: 10,
        }
    }

    #[test]
    fn failed_second_claim_rolls_back_the_entire_batch() {
        let mut db = Store::open(":memory:", 2).unwrap();
        let first_box = ready(&mut db);
        let second_box = db
            .create(
                Create {
                    attempt_id: "another".into(),
                    ..first_box.spec.clone()
                },
                first_box.runtime.clone(),
            )
            .unwrap();
        db.started(&second_box.id, Ok("another-boot".into()))
            .unwrap();
        let first = db.execute(&first_box.id, step()).unwrap();
        let second = db
            .execute(
                &second_box.id,
                Execute {
                    step_id: "second".into(),
                    ..step()
                },
            )
            .unwrap();
        // RAISE(ABORT) only undoes the failing statement. The transaction must undo the first one.
        db.db
            .execute_batch(
                "CREATE TEMP TRIGGER reject_second BEFORE UPDATE ON rollout_steps
            WHEN OLD.step='second' BEGIN SELECT RAISE(ABORT, 'second claim failed'); END",
            )
            .unwrap();
        let failure = db.claim(2).unwrap_err();
        assert!(
            matches!(failure, Error::Internal(message) if message.contains("second claim failed"))
        );
        for id in [&first.id, &second.id] {
            let op = db.operation(id).unwrap();
            assert_eq!(op.state, StepState::Pending);
            assert!(op.started_at_ms.is_none() && op.verdict.is_none());
        }
        db.db.execute_batch("DROP TRIGGER reject_second").unwrap();
        let claimed = db.claim(2).unwrap();
        assert_eq!(
            claimed.iter().map(|(_, op)| &op.id).collect::<Vec<_>>(),
            [&first.id, &second.id]
        );
        assert!(db.claim(2).unwrap().is_empty());
    }

    #[test]
    fn execution_classification_survives_context_and_ambiguous_text() {
        use crate::sandbox::runtime::{RuntimeError, decode};
        // Exactly the same display text must permit all three outcomes.
        let detail = "command deadline exceeded";
        let guest = decode::<Output>(
            br#"{"reason_code":"deadline_exceeded","error":"command deadline exceeded"}"#,
        )
        .unwrap_err();
        for (error, origin, code) in [
            (guest, Some(DeadlineOrigin::Guest), "deadline_exceeded"),
            (
                RuntimeError::host_deadline(detail),
                Some(DeadlineOrigin::Host),
                "deadline_exceeded",
            ),
            (RuntimeError::from(detail), None, "runtime_error"),
        ] {
            let mut db = Store::open(":memory:", 1).unwrap();
            let s = ready(&mut db);
            let op = db.execute(&s.id, step()).unwrap();
            db.claim(1).unwrap();
            db.finish(&op.id, Err(error.context("dispatch"))).unwrap();
            let op = db.operation(&op.id).unwrap();
            let s = db.sandbox(&s.id).unwrap();
            assert_eq!(
                op.error.as_deref(),
                Some("dispatch: command deadline exceeded")
            );
            assert_eq!(op.reason_code.as_deref(), Some(code));
            assert_eq!(op.deadline_origin, origin);
            assert_eq!(s.deadline_origin, origin);
            assert_eq!(
                op.verdict.as_ref().map(|v| v.outcome),
                if origin.is_none() {
                    Some(GradeOutcome::InfrastructureFailure)
                } else {
                    None
                }
            );
        }
    }

    #[test]
    fn history_resumes_at_an_operation_and_observes_updates_after_close() {
        let mut db = Store::open(":memory:", 1).unwrap();
        let s = ready(&mut db);
        let first = db.execute(&s.id, step()).unwrap();
        db.claim(1).unwrap();
        db.finish(
            &first.id,
            Ok(Output {
                guest_elapsed_ms: None,
                docker_timing: None,
                stdout: String::from("observation"),
                stderr: String::new(),
                exit_code: 0,
                stdout_truncated: false,
                stderr_truncated: false,
            }),
        )
        .unwrap();
        let next = db
            .execute(
                &s.id,
                Execute {
                    step_id: "second".into(),
                    ..step()
                },
            )
            .unwrap();
        let page = db.history(&s.id, None, 1).unwrap();
        assert_eq!(page.steps.len(), 1);
        assert_eq!(page.next_after.as_deref(), Some(first.id.as_str()));
        db.close(&s.id, None).unwrap();
        db.deleted(&s.id).unwrap();
        let page = db.history(&s.id, page.next_after.as_deref(), 1).unwrap();
        assert!(page.next_after.is_none());
        assert_eq!(page.steps.len(), 1);
        assert_eq!(page.steps[0].id, next.id);
        assert_eq!(page.steps[0].state, StepState::Cancelled);
        assert!(
            db.history(&s.id, Some(&next.id), 1)
                .unwrap()
                .steps
                .is_empty()
        );
    }

    #[test]
    fn cancellation_wins_against_late_admission_and_checks_the_spec() {
        let mut db = Store::open(":memory:", 1).unwrap();
        let spec = Create {
            attempt_id: "cancelled".into(),
            template: "test".into(),
            ttl: 60,
        };
        assert!(db.cancel_attempt(&spec).unwrap().is_none());
        assert!(db.cancel_attempt(&spec).unwrap().is_none());
        let rt = Template::Docker {
            image: "fixture".into(),
        };
        assert!(matches!(
            db.create(spec.clone(), rt),
            Err(Error::Conflict(_))
        ));
        let different = Create { ttl: 61, ..spec };
        assert!(matches!(
            db.cancel_attempt(&different),
            Err(Error::Conflict(_))
        ));
        assert_eq!(db.capacity().unwrap().available, 1);
    }

    #[test]
    fn pruning_payload_preserves_history_and_retry_identity() {
        let mut db = Store::open(":memory:", 1).unwrap();
        let s = ready(&mut db);
        let op = db.execute(&s.id, step()).unwrap();
        db.claim(1).unwrap();
        assert_eq!(db.prune_outputs(i64::MAX).unwrap(), 0);
        db.finish(
            &op.id,
            Ok(Output {
                guest_elapsed_ms: None,
                docker_timing: None,
                stdout: "saved".into(),
                stderr: String::new(),
                exit_code: 0,
                stdout_truncated: false,
                stderr_truncated: false,
            }),
        )
        .unwrap();
        let finished = db.operation(&op.id).unwrap().finished_at_ms.unwrap();
        assert_eq!(db.prune_outputs(finished - 1).unwrap(), 0);
        assert_eq!(db.prune_outputs(finished).unwrap(), 1);
        assert_eq!(db.prune_outputs(finished).unwrap(), 0);
        assert_eq!(db.verdict(&op.id).unwrap(), None);
        let grade = Grade {
            outcome: GradeOutcome::Passed,
            reason: None,
        };
        let saved = db.record_verdict(&op.id, grade.clone()).unwrap();
        assert_eq!(db.record_verdict(&op.id, grade).unwrap(), saved);
        assert_eq!(
            db.history(&s.id, None, 10).unwrap().steps[0].verdict,
            Some(saved)
        );
        assert!(matches!(db.operation(&op.id), Err(Error::Gone(_))));
        assert!(matches!(db.execute(&s.id, step()), Err(Error::Gone(_))));
        assert!(matches!(
            db.execute(
                &s.id,
                Execute {
                    timeout: 11,
                    ..step()
                }
            ),
            Err(Error::Conflict(_))
        ));
        assert!(db.claim(1).unwrap().is_empty());
        assert_eq!(db.history(&s.id, None, 10).unwrap().steps[0].id, op.id);
    }

    #[test]
    fn legacy_results_are_readable_and_start_a_retention_clock_on_upgrade() {
        let path = std::env::temp_dir().join(format!(
            "knight-upgrade-{}-{}.sqlite",
            std::process::id(),
            now()
        ));
        let path = path.to_str().unwrap();
        let mut db = Store::open(path, 1).unwrap();
        let s = ready(&mut db);
        let op = db.execute(&s.id, step()).unwrap();
        db.db.execute("UPDATE rollout_steps SET body=? WHERE id=?", params![
            serde_json::json!({
                "id":op.id, "sandbox_id":s.id, "spec":{"step_id":"first","argv":["echo","action"],"timeout":10},
                "state":"exited", "exit_code":0, "stdout":"legacy", "stderr":"",
                "stdout_truncated":false, "stderr_truncated":false, "error":null
            }).to_string(), op.id
        ]).unwrap();
        drop(db);
        let upgrade = now();
        let db = Store::open(path, 1).unwrap();
        let original = db.execute(&s.id, step()).unwrap();
        assert!(original.verdict.is_none());
        assert!(original.finished_at_ms.is_none());
        assert_eq!(original.output.unwrap().stdout, "legacy");
        assert_eq!(db.prune_outputs(upgrade - 1).unwrap(), 0);
        assert_eq!(db.prune_outputs(now()).unwrap(), 1);
        assert!(matches!(db.operation(&op.id), Err(Error::Gone(_))));
        drop(db);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn capacity_counts_all_live_states_and_wakes_readers_after_deletion() {
        let mut db = Store::open(":memory:", 2).unwrap();
        let live = ready(&mut db);
        let mut spec = live.spec.clone();
        spec.attempt_id = "second".into();
        db.create(spec, live.runtime.clone()).unwrap();
        let status = db.capacity().unwrap();
        assert_eq!((status.pending, status.ready, status.available), (1, 1, 0));
        let release = db.slot_released.subscribe();
        db.close(&live.id, None).unwrap();
        let status = db.capacity().unwrap();
        assert_eq!(
            (status.pending, status.closing, status.available),
            (1, 1, 0)
        );
        assert!(!release.has_changed().unwrap());
        db.deleted(&live.id).unwrap();
        assert!(release.has_changed().unwrap());
        assert_eq!(db.capacity().unwrap().available, 1);
    }

    #[test]
    fn interrupted_step_and_workspace_retire_together() {
        let mut db = Store::open(":memory:", 1).unwrap();
        let sandbox = ready(&mut db);
        let op = db.execute(&sandbox.id, step()).unwrap();
        assert_eq!(db.claim(1).unwrap().len(), 1);
        db.recover().unwrap();
        assert_eq!(db.inspect(&sandbox.id).unwrap().state, State::Closing);
        assert_eq!(
            db.execute(&sandbox.id, step()).unwrap().state,
            StepState::Unknown
        );
        db.finish(
            &op.id,
            Ok(Output {
                guest_elapsed_ms: None,
                docker_timing: None,
                stdout: String::new(),
                stderr: String::new(),
                exit_code: 0,
                stdout_truncated: false,
                stderr_truncated: false,
            }),
        )
        .unwrap();
        assert_eq!(db.operation(&op.id).unwrap().state, StepState::Unknown);
        assert!(db.claim(1).unwrap().is_empty());
    }

    #[test]
    fn pending_command_survives_restart_until_workspace_is_verified() {
        let mut db = Store::open(":memory:", 1).unwrap();
        let sandbox = ready(&mut db);
        let op = db.execute(&sandbox.id, step()).unwrap();
        db.recover().unwrap();
        assert!(db.claim(1).unwrap().is_empty());
        db.started(&sandbox.id, Ok("first-boot".into())).unwrap();
        assert_eq!(db.claim(1).unwrap()[0].1.id, op.id);
        assert!(db.claim(1).unwrap().is_empty());
    }

    #[test]
    fn expired_or_closed_workspace_cannot_dispatch_a_queued_step() {
        let mut db = Store::open(":memory:", 1).unwrap();
        let mut s = ready(&mut db);
        let op = db.execute(&s.id, step()).unwrap();
        s.expires_at_ms = now() - 1;
        save_box(&db.db, &s).unwrap();
        assert!(db.claim(1).unwrap().is_empty());
        assert_eq!(db.existing(&s.spec).unwrap().unwrap().state, State::Closing);
        assert_eq!(db.operation(&op.id).unwrap().state, StepState::Cancelled);
        db.deleted(&s.id).unwrap();
        assert_eq!(db.existing(&s.spec).unwrap().unwrap().state, State::Closed);
    }
}
