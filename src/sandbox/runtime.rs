//! Local execution backend selection and the shared guest response protocol.
use super::{Error, docker::Docker, firecracker::Firecracker, model::*};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fmt};

pub type RuntimeResult<T> = std::result::Result<T, RuntimeError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeErrorKind {
    GuestDeadline,
    HostDeadline,
    Failure,
}

#[derive(Debug)]
pub struct RuntimeError {
    pub kind: RuntimeErrorKind,
    message: String,
}

impl RuntimeError {
    pub fn guest_deadline(message: impl Into<String>) -> Self {
        Self {
            kind: RuntimeErrorKind::GuestDeadline,
            message: message.into(),
        }
    }

    pub fn host_deadline(message: impl Into<String>) -> Self {
        Self {
            kind: RuntimeErrorKind::HostDeadline,
            message: message.into(),
        }
    }

    pub fn context(mut self, context: &str) -> Self {
        self.message = format!("{context}: {}", self.message);
        self
    }
}

impl From<String> for RuntimeError {
    fn from(message: String) -> Self {
        Self {
            kind: RuntimeErrorKind::Failure,
            message,
        }
    }
}
impl From<&str> for RuntimeError {
    fn from(message: &str) -> Self {
        message.to_owned().into()
    }
}
impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for RuntimeError {}

// Two 64 KiB streams, worst case JSON escaping plus envelope.
pub const WIRE_LIMIT: usize = 800_000;
pub trait Runtime: Send + Sync {
    fn ensure_running(&self, s: &Sandbox) -> RuntimeResult<String>;
    fn delete(&self, s: &Sandbox) -> RuntimeResult<()>;
    fn execute(&self, s: &Sandbox, spec: &Execute) -> RuntimeResult<Output>;
}

pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> RuntimeResult<T> {
    let value: Value =
        serde_json::from_slice(bytes).map_err(|e| format!("invalid guest response: {e}"))?;
    if value.get("reason_code").and_then(Value::as_str) == Some("deadline_exceeded") {
        return Err(RuntimeError::guest_deadline(
            value
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("guest command deadline exceeded"),
        ));
    }
    if let Some(e) = value.get("error").and_then(Value::as_str) {
        return Err(format!("guest runner: {e}").into());
    }
    serde_json::from_value(value)
        .map_err(|e| RuntimeError::from(format!("incomplete guest response: {e}")))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Config {
    templates: BTreeMap<String, Template>,
    firecracker_config: Option<String>,
}
pub struct Runtimes {
    config: Config,
    microvm: Option<Firecracker>,
}
impl Runtimes {
    pub fn open(path: Option<&str>) -> RuntimeResult<Self> {
        let config: Config = match path {
            Some(path) => serde_json::from_slice(&std::fs::read(path).map_err(|e| e.to_string())?)
                .map_err(|e| e.to_string())?,
            None => Config::default(),
        };
        let microvm = config
            .firecracker_config
            .as_deref()
            .map(Firecracker::open)
            .transpose()?;
        for template in config.templates.values() {
            match template {
                Template::Docker { image } => Docker::validate_image(image)?,
                Template::Firecracker { profile } => {
                    Firecracker::validate_profile(microvm.as_ref(), profile)?
                }
            }
        }
        Ok(Self { config, microvm })
    }
    pub fn resolve(&self, key: &str) -> super::Result<Template> {
        let template = match self.config.templates.get(key) {
            Some(t) => t.clone(),
            None if self.config.templates.is_empty() && Docker::pinned(key) => {
                Template::Docker { image: key.into() }
            }
            None => {
                return Err(Error::Invalid(
                    "unknown template (supply a configured name or cached image digest)".into(),
                ));
            }
        };
        if let Template::Firecracker { profile } = &template {
            self.microvm
                .as_ref()
                .ok_or_else(|| Error::Unavailable("Firecracker configuration missing".into()))?
                .admission(profile)
                .map_err(|e| Error::Unavailable(e.to_string()))?;
        }
        Ok(template)
    }
    pub fn capabilities(&self) -> Value {
        json!({"templates":self.config.templates,"docker":Docker::capabilities(),
            "firecracker":Firecracker::capabilities(self.microvm.as_ref())})
    }
    fn select(&self, s: &Sandbox) -> RuntimeResult<&dyn Runtime> {
        match s.runtime {
            Template::Docker { .. } => Ok(&Docker),
            Template::Firecracker { .. } => self
                .microvm
                .as_ref()
                .map(|m| m as &dyn Runtime)
                .ok_or_else(|| "restore Firecracker configuration to manage this sandbox".into()),
        }
    }
}
impl Runtime for Runtimes {
    fn ensure_running(&self, s: &Sandbox) -> RuntimeResult<String> {
        self.select(s)?.ensure_running(s)
    }
    fn delete(&self, s: &Sandbox) -> RuntimeResult<()> {
        self.select(s)?.delete(s)
    }
    fn execute(&self, s: &Sandbox, spec: &Execute) -> RuntimeResult<Output> {
        let runtime = self.select(s)?;
        if let Some(action) = &spec.file {
            let command = Execute {
                argv: action.argv(),
                file: None,
                step_id: spec.step_id.clone(),
                timeout: spec.timeout,
            };
            return runtime.execute(s, &command);
        }
        runtime.execute(s, spec)
    }
}
