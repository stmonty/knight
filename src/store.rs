//! Durable read/decide/write transactions.
use crate::core::{lease_duration, valid_name};
use crate::{Error, Result, Status, Submit, Task};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

/// SQLite owns serialization across processes. Transactions encompass read/decide/write.
pub struct Queue {
    connection: Connection,
}
impl Queue {
    pub fn open(path: &str) -> Result<Self> {
        let connection = Connection::open(path)?;
        connection.busy_timeout(std::time::Duration::from_secs(5))?;
        connection.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS tasks (id TEXT PRIMARY KEY, queue TEXT NOT NULL, active INTEGER NOT NULL, data TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS tasks_active ON tasks(queue, active);
            CREATE INDEX IF NOT EXISTS tasks_ready ON tasks(queue,json_extract(data,'$.status'),json_extract(data,'$.available_at_ms'),id) WHERE active=1;
            CREATE INDEX IF NOT EXISTS tasks_expiry ON tasks(queue,json_extract(data,'$.status'),json_extract(data,'$.lease.expires_at_ms'),id) WHERE active=1;")?;
        Ok(Self { connection })
    }
    fn read(c: &Connection, id: &str) -> Result<Task> {
        let data: Option<String> = c
            .query_row("SELECT data FROM tasks WHERE id=?1", [id], |r| r.get(0))
            .optional()?;
        Ok(serde_json::from_str(&data.ok_or(Error::Missing)?)?)
    }
    fn write(c: &Connection, task: &Task) -> Result<()> {
        c.execute("INSERT INTO tasks(id,queue,active,data) VALUES (?1,?2,?3,?4) ON CONFLICT(id) DO UPDATE SET active=excluded.active,data=excluded.data",
            params![task.request.id, task.request.queue, matches!(task.status, Status::Ready | Status::Running), serde_json::to_string(task)?])?;
        Ok(())
    }
    pub fn submit(&mut self, request: Submit, now: i64) -> Result<Task> {
        let task = Task::new(request, now)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match Self::read(&tx, &task.request.id) {
            Ok(existing) => {
                if existing.request != task.request {
                    return Err(Error::Conflict(
                        "id already exists with different request".into(),
                    ));
                }
                return Ok(existing);
            }
            Err(Error::Missing) => (),
            Err(e) => return Err(e),
        }
        Self::write(&tx, &task)?;
        tx.commit()?;
        Ok(task)
    }
    pub fn get(&mut self, id: &str, now: i64) -> Result<Task> {
        self.update(id, now, |_| Ok(()))
    }
    pub fn update(
        &mut self,
        id: &str,
        now: i64,
        change: impl FnOnce(&mut Task) -> Result<()>,
    ) -> Result<Task> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut task = Self::read(&tx, id)?;
        task.expire(now);
        // Persist expiry even when the incoming command has a stale lease.
        let result = change(&mut task);
        if result.is_ok() {
            Self::write(&tx, &task)?;
        } else {
            let mut expired = Self::read(&tx, id)?;
            expired.expire(now);
            Self::write(&tx, &expired)?;
        }
        tx.commit()?;
        result?;
        Ok(task)
    }
    pub fn claim(
        &mut self,
        queue: &str,
        worker: &str,
        lease_ms: i64,
        now: i64,
    ) -> Result<Option<Task>> {
        lease_duration(lease_ms)?;
        if !valid_name(queue) || !valid_name(worker) {
            return Err(Error::Invalid("invalid queue or worker".into()));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Recover a bounded batch: a large backlog must not load every payload
        // into memory or hold the writer transaction for the entire queue.
        let expired = {
            let mut stmt = tx.prepare(
                "SELECT data FROM tasks WHERE queue=?1 AND active=1
                AND json_extract(data,'$.status')='running'
                AND json_extract(data,'$.lease.expires_at_ms')<=?2
                ORDER BY json_extract(data,'$.lease.expires_at_ms'),id LIMIT 32",
            )?;
            let rows = stmt.query_map(params![queue, now], |r| r.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for data in expired {
            let mut task: Task = serde_json::from_str(&data)?;
            task.expire(now);
            Self::write(&tx, &task)?;
        }
        let chosen: Option<String> = tx
            .query_row(
                "SELECT data FROM tasks WHERE queue=?1 AND active=1
            AND json_extract(data,'$.status')='ready'
            AND json_extract(data,'$.available_at_ms')<=?2
            AND COALESCE(json_extract(data,'$.observed_at_ms'),0)<=?2
            ORDER BY json_extract(data,'$.available_at_ms'),id LIMIT 1",
                params![queue, now],
                |r| r.get(0),
            )
            .optional()?;
        let result = if let Some(data) = chosen {
            let mut task: Task = serde_json::from_str(&data)?;
            task.claim(worker, lease_ms, now)?;
            Self::write(&tx, &task)?;
            Some(task)
        } else {
            None
        };
        tx.commit()?;
        Ok(result)
    }
}
