use super::Error;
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
    pub fn validate(&self) -> Result<(), Error> {
        if !key(&self.attempt_id) || !key(&self.template) {
            return Err(Error::Invalid(
                "attempt_id and template require 1..200 bytes without control characters".into(),
            ));
        }
        if !(1..=86400).contains(&self.ttl) {
            return Err(Error::Invalid("ttl must be 1..86400 seconds".into()));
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
    pub admitted_at_ms: Option<i64>,
    pub ready_at_ms: Option<i64>,
    pub reason_code: Option<String>,
    pub deadline_origin: Option<DeadlineOrigin>,
    pub verdict: Option<Verdict>,
    pub incarnation: Option<String>,
    pub state: State,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Execute {
    pub step_id: String,
    #[serde(default)]
    pub argv: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<FileAction>,
    pub timeout: u32,
}

pub const FILE_LIMIT: usize = 48 * 1024;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum FileAction {
    Read { path: String },
    Write { path: String, data: String },
}

impl FileAction {
    fn validate(&self) -> Result<(), Error> {
        use base64::{Engine, engine::general_purpose::STANDARD};
        let path = match self {
            Self::Read { path } => path,
            Self::Write { path, data } => {
                if data.len() > FILE_LIMIT.div_ceil(3) * 4 || STANDARD.decode(data).is_err() {
                    return Err(Error::Invalid(
                        "file data must be base64 and at most 48 KiB decoded".into(),
                    ));
                }
                path
            }
        };
        if path.len() > 1024
            || path.contains('\0')
            || path.split('/').any(|part| matches!(part, "" | "." | ".."))
        {
            return Err(Error::Invalid(
                "expected a relative workspace file path".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn argv(&self) -> Vec<String> {
        let mut argv = vec![
            "python3".into(),
            "-ISB".into(),
            "-c".into(),
            include_str!("../../guest/workspace.py").into(),
        ];
        match self {
            Self::Read { path } => argv.extend(["read".into(), path.clone()]),
            Self::Write { path, data } => argv.extend(["write".into(), path.clone(), data.clone()]),
        }
        argv
    }
}

impl Execute {
    pub fn validate(&self) -> Result<(), Error> {
        if !key(&self.step_id) || !(1..=3600).contains(&self.timeout) {
            return Err(Error::Invalid(
                "supply a step_id and timeout of 1..3600 seconds".into(),
            ));
        }
        if let Some(file) = &self.file {
            if !self.argv.is_empty() {
                return Err(Error::Invalid("choose either argv or file".into()));
            }
            return file.validate();
        }
        if self.argv.is_empty()
            || self.argv[0].is_empty()
            || self.argv.len() > 128
            || self.argv.iter().any(|s| s.contains('\0'))
            || self.argv.iter().map(String::len).sum::<usize>() > 32768
        {
            return Err(Error::Invalid(
                "argv needs 1..128 arguments, at most 32768 bytes total, without NUL".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ExecTiming {
    pub precheck_ms: u64,
    pub guest_roundtrip_ms: u64,
    pub postcheck_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Output {
    pub guest_elapsed_ms: Option<u64>,
    pub docker_timing: Option<ExecTiming>,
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

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DeadlineOrigin {
    Guest,
    Host,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GradeOutcome {
    Passed,
    StudentFailure,
    InfrastructureFailure,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Grade {
    pub outcome: GradeOutcome,
    pub reason: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VerdictSource {
    Trainer,
    Runtime,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Verdict {
    pub outcome: GradeOutcome,
    pub source: VerdictSource,
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Operation {
    pub id: String,
    pub sandbox_id: String,
    pub spec: Execute,
    pub state: StepState,
    #[serde(
        default,
        rename = "output_expired",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub expired: bool,
    pub submitted_at_ms: Option<i64>,
    pub started_at_ms: Option<i64>,
    pub finished_at_ms: Option<i64>,
    pub reason_code: Option<String>,
    pub deadline_origin: Option<DeadlineOrigin>,
    pub verdict: Option<Verdict>,
    #[serde(flatten)]
    pub output: Option<Output>,
    pub error: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct StepSummary {
    pub id: String,
    pub step_id: String,
    pub state: StepState,
    pub verdict: Option<Verdict>,
}

#[derive(Debug, Serialize)]
pub struct StepHistory {
    pub steps: Vec<StepSummary>,
    pub next_after: Option<String>,
}
