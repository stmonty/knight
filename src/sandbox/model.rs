use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize)]
pub struct Capacity {
    pub limit: usize,
    pub pending: usize,
    pub ready: usize,
    pub closing: usize,
    pub available: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Create {
    pub attempt_id: String,
    pub template: String,
    pub ttl: u32,
}

fn key(value: &str) -> bool {
    (1..=200).contains(&value.len()) && !value.chars().any(char::is_control)
}

impl Create {
    pub fn validate(&self) -> Result<(), String> {
        if !key(&self.attempt_id) || !key(&self.template) {
            return Err(
                "invalid: attempt_id and template require 1..200 bytes without control characters"
                    .into(),
            );
        }
        if !(1..=86400).contains(&self.ttl) {
            return Err("invalid: ttl must be 1..86400 seconds".into());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "backend", rename_all = "snake_case", deny_unknown_fields)]
pub enum Template {
    Docker { image: String },
    Firecracker { profile: String },
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Pending,
    Ready,
    Closing,
    Closed,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Sandbox {
    pub id: String,
    pub spec: Create,
    pub runtime: Template,
    pub expires_at_ms: i64,
    pub incarnation: Option<String>,
    pub state: State,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Execute {
    pub step_id: String,
    pub argv: Vec<String>,
    pub timeout: u32,
}

impl Execute {
    pub fn validate(&self) -> Result<(), String> {
        if !key(&self.step_id) || !(1..=3600).contains(&self.timeout) {
            return Err("invalid: supply a step_id and timeout of 1..3600 seconds".into());
        }
        if self.argv.is_empty()
            || self.argv[0].is_empty()
            || self.argv.len() > 128
            || self.argv.iter().any(|s| s.contains('\0'))
            || self.argv.iter().map(String::len).sum::<usize>() > 32768
        {
            return Err(
                "invalid: argv needs 1..128 arguments, at most 32768 bytes total, without NUL"
                    .into(),
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Output {
    pub stdout: String,
    pub stderr: String,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
    pub exit_code: i32,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StepState {
    Pending,
    Running,
    Exited,
    Unknown,
    Cancelled,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Operation {
    pub id: String,
    pub sandbox_id: String,
    pub spec: Execute,
    pub state: StepState,
    #[serde(flatten)]
    pub output: Option<Output>,
    pub error: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct StepSummary {
    pub id: String,
    pub step_id: String,
    pub state: StepState,
}

#[derive(Debug, Serialize)]
pub struct StepHistory {
    pub steps: Vec<StepSummary>,
    pub next_after: Option<String>,
}
