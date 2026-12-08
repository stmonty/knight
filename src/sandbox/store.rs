//! A daemon holds the exclusive database lock. Runtime calls never hold this mutex.
use super::model::*;
use rusqlite::{Connection, OptionalExtension, params};
use serde::de::DeserializeOwned;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Notify, watch};

pub type Result<T> = std::result::Result<T, String>;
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

fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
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
fn retire(db: &Connection, s: &mut Sandbox, reason: Option<String>) -> Result<()> {
    if s.state == State::Closed {
        return Ok(());
    }
    s.state = State::Closing;
    if reason.is_some() {
        s.error = reason;
    }
    save_box(db, s)?;
    db.execute("UPDATE rollout_steps SET body=json_set(body,'$.state',CASE WHEN state='running' THEN 'unknown' ELSE 'cancelled' END,'$.error',?)
        WHERE sandbox_id=? AND state IN ('pending','running')",params![s.error.as_deref().unwrap_or("sandbox closed by trainer"), s.id]).map_err(err)?;
    Ok(())
}

impl Store {
    pub fn open(path: &str, capacity: usize) -> Result<Self> {
        let db = Connection::open(path).map_err(err)?;
        db.busy_timeout(std::time::Duration::from_secs(5))
            .map_err(err)?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS rollout_boxes (
            id TEXT PRIMARY KEY, attempt TEXT NOT NULL UNIQUE, body TEXT NOT NULL,
            state TEXT AS (json_extract(body,'$.state')), expiry INTEGER AS (json_extract(body,'$.expires_at_ms')));
        CREATE INDEX IF NOT EXISTS rollout_box_work ON rollout_boxes(state,expiry);
        CREATE TABLE IF NOT EXISTS rollout_steps (
            id TEXT PRIMARY KEY, sandbox_id TEXT NOT NULL, step TEXT NOT NULL, body TEXT NOT NULL,
            state TEXT AS (json_extract(body,'$.state')), UNIQUE(sandbox_id,step));
        CREATE UNIQUE INDEX IF NOT EXISTS rollout_one_step ON rollout_steps(sandbox_id) WHERE state IN ('pending','running');
        CREATE INDEX IF NOT EXISTS rollout_step_work ON rollout_steps(state);
        CREATE INDEX IF NOT EXISTS rollout_step_history ON rollout_steps(sandbox_id);").map_err(err)?;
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
        let old: Option<Sandbox> = read(
            &self.db,
            "SELECT body FROM rollout_boxes WHERE attempt=?",
            [&spec.attempt_id],
        )?;
        if old.as_ref().is_some_and(|s| &s.spec != spec) {
            return Err("conflict: attempt_id already has a different specification".into());
        }
        old.map(|s| self.expire(s)).transpose()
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
            return Err("capacity: all sandbox slots are occupied".into());
        }
        let s = Sandbox {
            id: self.id()?,
            expires_at_ms: now() + i64::from(spec.ttl) * 1000,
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
        read(&self.db, "SELECT body FROM rollout_boxes WHERE id=?", [id])?.ok_or("not found".into())
    }
    fn expire(&mut self, s: Sandbox) -> Result<Sandbox> {
        if matches!(s.state, State::Ready | State::Pending) && s.expires_at_ms <= now() {
            return self.close(&s.id, Some("sandbox TTL expired".into()));
        }
        Ok(s)
    }
    pub fn inspect(&mut self, id: &str) -> Result<Sandbox> {
        let s = self.sandbox(id)?;
        self.expire(s)
    }
    pub fn operation(&self, id: &str) -> Result<Operation> {
        read(&self.db, "SELECT body FROM rollout_steps WHERE id=?", [id])?.ok_or("not found".into())
    }
    pub fn history(&self, id: &str, after: Option<&str>, limit: usize) -> Result<StepHistory> {
        if !(1..=100).contains(&limit) {
            return Err("invalid: limit must be 1..100".into());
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
                .ok_or("invalid: unknown history cursor for sandbox")?,
            None => 0,
        };
        let mut steps: Vec<StepSummary> = list(
            &self.db,
            "SELECT json_object('id',id,'step_id',step,'state',state)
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
                Ok(old)
            } else {
                Err("conflict: step_id already has a different specification".into())
            };
        }
        let s = self.sandbox(id)?;
        if s.state != State::Ready || s.expires_at_ms <= now() {
            return Err("conflict: sandbox is not ready".into());
        }
        let busy:bool = self.db.query_row("SELECT EXISTS(SELECT 1 FROM rollout_steps WHERE sandbox_id=? AND state IN ('pending','running'))",[id],|r|r.get(0)).map_err(err)?;
        if busy {
            return Err("conflict: a step is already active".into());
        }
        let op = Operation {
            id: self.id()?,
            sandbox_id: id.into(),
            spec,
            state: StepState::Pending,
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
        let mut s = self.sandbox(id)?;
        let tx = self.db.transaction().map_err(err)?;
        retire(&tx, &mut s, reason)?;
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
            self.close(&s.id, Some("sandbox TTL expired".into()))?;
        }
        list(
            &self.db,
            "SELECT body FROM rollout_boxes WHERE state IN ('pending','closing')",
            [],
        )
    }
    pub fn started(&mut self, id: &str, outcome: Result<String>) -> Result<()> {
        let mut s = self.inspect(id)?;
        if s.state != State::Pending {
            return Ok(());
        }
        match outcome {
            Err(e) => {
                self.close(id, Some(e))?;
                return Ok(());
            }
            Ok(token) => s.incarnation = Some(token),
        }
        s.state = State::Ready;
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
    pub fn claim(&self, limit: usize) -> Result<Vec<(Sandbox, Operation)>> {
        let pending = list::<Operation>(
            &self.db,
            "SELECT o.body FROM rollout_steps o JOIN rollout_boxes b ON b.id=o.sandbox_id
            WHERE o.state='pending' AND b.state='ready' AND b.expiry>? ORDER BY o.rowid LIMIT ?",
            params![now(), limit],
        )?;
        let mut work = Vec::new();
        for mut op in pending {
            let s = self.sandbox(&op.sandbox_id)?;
            op.state = StepState::Running;
            save_step(&self.db, &op)?;
            work.push((s, op));
        }
        Ok(work)
    }
    pub fn finish(&mut self, id: &str, result: Result<Output>) -> Result<()> {
        let mut op = self.operation(id)?;
        if op.state != StepState::Running || self.inspect(&op.sandbox_id)?.state != State::Ready {
            return Ok(());
        }
        match result {
            Ok(output) => {
                op.state = StepState::Exited;
                op.output = Some(output);
                save_step(&self.db, &op)?;
                self.readers.remove(&op.sandbox_id);
                Ok(())
            }
            Err(e) => self.close(&op.sandbox_id, Some(e)).map(|_| ()),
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
            timeout: 10,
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
