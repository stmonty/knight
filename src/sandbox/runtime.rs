//! Local Docker and Firecracker execution. Both use the same guest result format.
use super::{firecracker::Firecracker, model::*, store::Result};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::Read,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const AGENT: &str = include_str!("../../guest/agent.py");
// Two 64 KiB streams, worst case JSON escaping plus envelope.
pub const WIRE_LIMIT: usize = 800_000;
pub trait Runtime: Send + Sync {
    fn ensure_running(&self, s: &Sandbox) -> Result<String>;
    fn delete(&self, s: &Sandbox) -> Result<()>;
    fn execute(&self, s: &Sandbox, spec: &Execute) -> Result<Output>;
}

pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let value: Value =
        serde_json::from_slice(bytes).map_err(|e| format!("invalid guest response: {e}"))?;
    if let Some(e) = value.get("error").and_then(Value::as_str) {
        return Err(format!("guest runner: {e}"));
    }
    serde_json::from_value(value).map_err(|e| format!("incomplete guest response: {e}"))
}

struct Captured {
    text: Vec<u8>,
    clipped: bool,
}
fn capture(reader: impl Read) -> std::io::Result<Captured> {
    let mut buf = Vec::new();
    let mut reader = reader;
    reader
        .by_ref()
        .take(WIRE_LIMIT as u64 + 1)
        .read_to_end(&mut buf)?;
    let clipped = buf.len() > WIRE_LIMIT;
    if clipped {
        std::io::copy(&mut reader, &mut std::io::sink())?;
    }
    Ok(Captured { text: buf, clipped })
}
struct Cli {
    success: bool,
    out: Vec<u8>,
    error: String,
}
fn docker(args: &[&str], timeout: Duration) -> Result<Cli> {
    let mut child = Command::new("docker")
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("start docker: {e}"))?;
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let out = thread::spawn(move || capture(stdout));
    let err = thread::spawn(move || capture(stderr));
    let start = Instant::now();
    let status = loop {
        if let Some(code) = child.try_wait().map_err(|e| e.to_string())? {
            break code;
        }
        if start.elapsed() >= timeout {
            let _ = child.kill();
            let _ = child.wait();
            return Err("Docker deadline exceeded; execution outcome uncertain".into());
        }
        thread::sleep(Duration::from_millis(10));
    };
    let out = out
        .join()
        .map_err(|_| "stdout reader failed")?
        .map_err(|e| e.to_string())?;
    let err = err
        .join()
        .map_err(|_| "stderr reader failed")?
        .map_err(|e| e.to_string())?;
    if out.clipped || err.clipped {
        return Err("Docker response exceeded protocol limit".into());
    }
    Ok(Cli {
        success: status.success(),
        out: out.text,
        error: String::from_utf8_lossy(&err.text)
            .chars()
            .take(4096)
            .collect(),
    })
}
fn checked(args: &[&str], timeout: Duration) -> Result<Vec<u8>> {
    let res = docker(args, timeout)?;
    if res.success {
        Ok(res.out)
    } else {
        Err(format!("docker {}: {}", args[0], res.error))
    }
}
const CONTROL: Duration = Duration::from_secs(30);
struct Docker;
impl Docker {
    fn name(s: &Sandbox) -> String {
        format!("knight-{}", s.id)
    }
    fn inspect(s: &Sandbox) -> Result<Option<(bool, String)>> {
        let cli = docker(
            &[
                "inspect",
                "--type",
                "container",
                "--format",
                r#"{{index .Config.Labels "knight.sandbox"}} {{.State.Running}} {{.Id}}/{{.State.StartedAt}}"#,
                &Self::name(s),
            ],
            CONTROL,
        )?;
        if !cli.success {
            if cli.error.contains("No such container:") || cli.error.contains("No such object:") {
                return Ok(None);
            }
            return Err(format!("docker inspect: {}", cli.error));
        }
        let record = String::from_utf8_lossy(&cli.out);
        let (owner, state) = record
            .trim()
            .split_once(' ')
            .ok_or("invalid Docker inspect response")?;
        if owner != s.id {
            return Err("container ownership mismatch".into());
        }
        let (running, token) = state
            .split_once(' ')
            .ok_or("missing Docker start identity")?;
        Ok(Some((
            running.parse::<bool>().map_err(|e| e.to_string())?,
            token.into(),
        )))
    }
    fn incarnation(s: &Sandbox) -> Result<String> {
        match Self::inspect(s)? {
            Some((true, token)) if s.incarnation.as_ref().is_none_or(|old| old == &token) => {
                Ok(token)
            }
            _ => Err("rollout container or its writable workspace was lost".into()),
        }
    }
    fn probe(s: &Sandbox) -> Result<()> {
        let reply: Value = Self::guest(s, &["--ping"], CONTROL)?;
        if reply != json!({"ready":true}) {
            return Err("workspace readiness probe failed".into());
        }
        Ok(())
    }
    fn guest<T: DeserializeOwned>(
        s: &Sandbox,
        guest_args: &[&str],
        timeout: Duration,
    ) -> Result<T> {
        let name = Self::name(s);
        let mut args = vec!["exec", &name, "python3", "-IB", "-c", AGENT];
        args.extend_from_slice(guest_args);
        let bytes = checked(&args, timeout)?;
        decode(&bytes)
    }
}
impl Runtime for Docker {
    fn ensure_running(&self, s: &Sandbox) -> Result<String> {
        let Template::Docker { image } = &s.runtime else {
            return Err("invalid Docker template".into());
        };
        let name = Self::name(s);
        let state = Self::inspect(s)?;
        if s.incarnation.is_some() {
            let token = Self::incarnation(s)?;
            Self::probe(s)?;
            return Ok(token);
        }
        if state.is_none() {
            checked(
                &[
                    "create",
                    "--pull=never",
                    "--name",
                    &name,
                    "--label",
                    &format!("knight.sandbox={}", s.id),
                    "--network",
                    "none",
                    "--cap-drop",
                    "ALL",
                    "--security-opt",
                    "no-new-privileges",
                    "--pids-limit",
                    "128",
                    "--memory",
                    "512m",
                    "--memory-swap",
                    "512m",
                    "--cpus",
                    "1",
                    "--user",
                    "65534:65534",
                    "--read-only",
                    "--init",
                    "--tmpfs",
                    "/tmp:rw,nosuid,nodev,size=32m,mode=1777",
                    "--tmpfs",
                    "/workspace:rw,exec,nosuid,nodev,size=128m,uid=65534,gid=65534,mode=0700",
                    "--env",
                    "HOME=/workspace",
                    "--workdir",
                    "/workspace",
                    "--entrypoint",
                    "/bin/sh",
                    image,
                    "-ec",
                    "if [ -d /opt/knight/seed ]; then cp -R /opt/knight/seed/. /workspace/; chmod -R u+rwX /workspace; fi; touch /tmp/.knight-ready; exec sleep infinity",
                ],
                CONTROL,
            )?;
        }
        if !matches!(state, Some((true, _))) {
            checked(&["start", &name], CONTROL)?;
        }
        checked(
            &[
                "exec",
                &name,
                "sh",
                "-ec",
                "while [ ! -f /tmp/.knight-ready ]; do sleep 0.05; done",
            ],
            CONTROL,
        )?;
        Self::probe(s)?;
        Self::incarnation(s)
    }
    fn delete(&self, s: &Sandbox) -> Result<()> {
        if Self::inspect(s)?.is_some() {
            checked(&["rm", "-fv", &Self::name(s)], CONTROL)?;
        }
        if Self::inspect(s)?.is_some() {
            return Err("container removal not confirmed".into());
        }
        Ok(())
    }
    fn execute(&self, s: &Sandbox, spec: &Execute) -> Result<Output> {
        Self::incarnation(s)?;
        let seconds = spec.timeout.to_string();
        let mut argv = vec!["--exec", &seconds];
        argv.extend(spec.argv.iter().map(String::as_str));
        let output = Self::guest(s, &argv, Duration::from_secs(u64::from(spec.timeout)))?;
        Self::incarnation(s)?;
        Ok(output)
    }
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
fn pinned(image: &str) -> bool {
    let hash = image
        .rsplit_once("@sha256:")
        .map(|v| v.1)
        .or_else(|| image.strip_prefix("sha256:"));
    !image.starts_with('-')
        && !image.chars().any(char::is_whitespace)
        && hash.is_some_and(|h| h.len() == 64 && h.bytes().all(|c| c.is_ascii_hexdigit()))
}
impl Runtimes {
    pub fn open(path: Option<&str>) -> Result<Self> {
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
                Template::Docker { image } if !pinned(image) => {
                    return Err("Docker templates require an immutable image digest".into());
                }
                Template::Firecracker { profile }
                    if !microvm
                        .as_ref()
                        .is_some_and(|m| m.profiles().contains(profile)) =>
                {
                    return Err(format!("missing Firecracker profile {profile}"));
                }
                _ => (),
            }
        }
        Ok(Self { config, microvm })
    }
    pub fn resolve(&self, key: &str) -> Result<Template> {
        let template =
            match self.config.templates.get(key) {
                Some(t) => t.clone(),
                None if self.config.templates.is_empty() && pinned(key) => {
                    Template::Docker { image: key.into() }
                }
                None => return Err(
                    "invalid: unknown template (supply a configured name or cached image digest)"
                        .into(),
                ),
            };
        if let Template::Firecracker { profile } = &template {
            self.microvm
                .as_ref()
                .ok_or("unavailable: Firecracker configuration missing")?
                .admission(profile)
                .map_err(|e| format!("unavailable: {e}"))?;
        }
        Ok(template)
    }
    pub fn capabilities(&self) -> Value {
        json!({"templates":self.config.templates,"docker":{"exec":true,"scope":"local development"},
            "firecracker":{"guest_exec":true,"configured":self.microvm.is_some(),"kvm_accessible":super::firecracker::kvm_preflight().is_ok(),"experimental":true}})
    }
    fn select(&self, s: &Sandbox) -> Result<&dyn Runtime> {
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
    fn ensure_running(&self, s: &Sandbox) -> Result<String> {
        self.select(s)?.ensure_running(s)
    }
    fn delete(&self, s: &Sandbox) -> Result<()> {
        self.select(s)?.delete(s)
    }
    fn execute(&self, s: &Sandbox, spec: &Execute) -> Result<Output> {
        self.select(s)?.execute(s, spec)
    }
}
