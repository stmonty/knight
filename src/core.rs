//! Pure state transitions: no clock, filesystem, network, or database access.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

fn attempts_default() -> u32 {
    3
}
fn delay_default() -> i64 {
    1000
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Submit {
    pub id: String,
    pub queue: String,
    pub payload: Value,
    #[serde(default = "attempts_default")]
    pub max_attempts: u32,
    #[serde(default = "delay_default")]
    pub retry_delay_ms: i64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Ready,
    Running,
    Completed,
    Failed,
    Cancelled,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Lease {
    pub worker: String,
    pub generation: u32,
    pub expires_at_ms: i64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Task {
    /// Latest successful timed transition; guards against backward clock changes.
    #[serde(default)]
    pub observed_at_ms: i64,
    pub request: Submit,
    pub status: Status,
    pub attempts: u32,
    pub available_at_ms: i64,
    pub lease: Option<Lease>,
    pub result: Option<Value>,
    pub last_error: Option<String>,
}
pub(crate) fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}
pub(crate) fn lease_duration(ms: i64) -> Result<()> {
    if !(1..=3_600_000).contains(&ms) {
        return Err(Error::Invalid("lease_ms must be 1..3600000".into()));
    }
    Ok(())
}
pub const MAX_VALUE_BYTES: usize = 256 * 1024;

fn bounded_value(value: &Value) -> Result<()> {
    if serde_json::to_vec(value)?.len() > MAX_VALUE_BYTES {
        return Err(Error::Invalid("payload/result exceeds 256 KiB".into()));
    }
    Ok(())
}

impl Task {
    pub fn new(request: Submit, now: i64) -> Result<Self> {
        bounded_value(&request.payload)?;
        if now < 0 {
            return Err(Error::Invalid("time must be nonnegative".into()));
        }
        if !valid_name(&request.id)
            || !valid_name(&request.queue)
            || !(1..=1000).contains(&request.max_attempts)
            || !(0..=86_400_000).contains(&request.retry_delay_ms)
        {
            return Err(Error::Invalid(
                "invalid id, queue, max_attempts (1..1000), or retry_delay_ms (0..86400000)".into(),
            ));
        }
        Ok(Self {
            observed_at_ms: now,
            request,
            status: Status::Ready,
            attempts: 0,
            available_at_ms: now,
            lease: None,
            result: None,
            last_error: None,
        })
    }
    fn verify_time(&self, now: i64) -> Result<()> {
        if now < self.observed_at_ms {
            return Err(Error::Conflict(
                "clock moved backwards; retry after clock recovers".into(),
            ));
        }
        Ok(())
    }
    fn retry(&mut self, now: i64, reason: String) {
        self.observed_at_ms = self.observed_at_ms.max(now);
        self.last_error = Some(reason);
        self.lease = None;
        if self.attempts >= self.request.max_attempts {
            self.status = Status::Failed;
        } else {
            self.status = Status::Ready;
            let factor = 1_i64 << self.attempts.saturating_sub(1).min(31);
            let delay = self
                .request
                .retry_delay_ms
                .saturating_mul(factor)
                .min(86_400_000);
            self.available_at_ms = now.saturating_add(delay);
        }
    }
    pub fn expire(&mut self, now: i64) {
        if self.status == Status::Running
            && self.lease.as_ref().is_some_and(|l| now >= l.expires_at_ms)
        {
            self.retry(
                self.lease.as_ref().unwrap().expires_at_ms,
                "lease expired".into(),
            );
            self.observed_at_ms = self.observed_at_ms.max(now);
        }
    }
    pub fn claim(&mut self, worker: &str, lease_ms: i64, now: i64) -> Result<()> {
        lease_duration(lease_ms)?;
        self.verify_time(now)?;
        let expires_at_ms = now
            .checked_add(lease_ms)
            .ok_or_else(|| Error::Invalid("lease deadline overflow".into()))?;
        if !valid_name(worker) {
            return Err(Error::Invalid("invalid worker name".into()));
        }
        if self.status != Status::Ready || self.available_at_ms > now {
            return Err(Error::Conflict("task is not ready".into()));
        }
        self.observed_at_ms = now;
        self.attempts += 1;
        self.status = Status::Running;
        self.lease = Some(Lease {
            worker: worker.into(),
            generation: self.attempts,
            expires_at_ms,
        });
        Ok(())
    }
    fn verify(&self, worker: &str, generation: u32, now: i64) -> Result<()> {
        self.verify_time(now)?;
        if self.status != Status::Running
            || !self.lease.as_ref().is_some_and(|l| {
                l.worker == worker && l.generation == generation && now < l.expires_at_ms
            })
        {
            return Err(Error::Conflict(
                "stale, expired, or mismatched lease".into(),
            ));
        }
        Ok(())
    }
    pub fn renew(&mut self, worker: &str, generation: u32, lease_ms: i64, now: i64) -> Result<()> {
        lease_duration(lease_ms)?;
        self.verify(worker, generation, now)?;
        let deadline = now
            .checked_add(lease_ms)
            .ok_or_else(|| Error::Invalid("lease deadline overflow".into()))?;
        let lease = self.lease.as_mut().unwrap();
        lease.expires_at_ms = lease.expires_at_ms.max(deadline);
        self.observed_at_ms = now;
        Ok(())
    }
    pub fn complete(
        &mut self,
        worker: &str,
        generation: u32,
        result: Value,
        now: i64,
    ) -> Result<()> {
        self.verify(worker, generation, now)?;
        bounded_value(&result)?;
        self.observed_at_ms = now;
        self.status = Status::Completed;
        self.result = Some(result);
        self.lease = None;
        Ok(())
    }
    pub fn fail(&mut self, worker: &str, generation: u32, reason: String, now: i64) -> Result<()> {
        self.verify(worker, generation, now)?;
        if reason.len() > 16 * 1024 {
            return Err(Error::Invalid("error exceeds 16 KiB".into()));
        }
        self.retry(now, reason);
        Ok(())
    }
    pub fn cancel(&mut self) -> Result<()> {
        if self.status == Status::Cancelled {
            return Ok(());
        }
        if matches!(self.status, Status::Completed | Status::Failed) {
            return Err(Error::Conflict("task is already terminal".into()));
        }
        self.status = Status::Cancelled;
        self.lease = None;
        Ok(())
    }
}
