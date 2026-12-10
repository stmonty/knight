use super::{
    model::*,
    runtime::{Runtime, RuntimeError, RuntimeResult as Result, WIRE_LIMIT, decode},
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::{
    io::Read,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const AGENT: &str = include_str!("../../guest/agent.py");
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
            return Err(RuntimeError::host_deadline(format!(
                "docker {} deadline exceeded",
                args[0]
            )));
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
        Err(format!("docker {}: {}", args[0], res.error).into())
    }
}
const CONTROL: Duration = Duration::from_secs(30);
pub(super) struct Docker;
impl Docker {
    pub(super) fn capabilities() -> Value {
        json!({"exec": true, "scope": "local development"})
    }
    pub(super) fn validate_image(image: &str) -> Result<()> {
        if Self::pinned(image) {
            Ok(())
        } else {
            Err("Docker templates require an immutable image digest".into())
        }
    }

    pub(super) fn pinned(image: &str) -> bool {
        let hash = image
            .rsplit_once("@sha256:")
            .map(|v| v.1)
            .or_else(|| image.strip_prefix("sha256:"));
        !image.starts_with('-')
            && !image.chars().any(char::is_whitespace)
            && hash.is_some_and(|h| h.len() == 64 && h.bytes().all(|c| c.is_ascii_hexdigit()))
    }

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
            return Err(format!("docker inspect: {}", cli.error).into());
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
        let before = Instant::now();
        Self::incarnation(s).map_err(|e| e.context("container precheck"))?;
        let dispatch = Instant::now();
        let seconds = spec.timeout.to_string();
        let mut argv = vec!["--exec", &seconds];
        argv.extend(spec.argv.iter().map(String::as_str));
        let mut output: Output =
            Self::guest(s, &argv, Duration::from_secs(u64::from(spec.timeout)))?;
        let received = Instant::now();
        Self::incarnation(s).map_err(|e| e.context("container postcheck"))?;
        output.docker_timing = Some(ExecTiming {
            precheck_ms: (dispatch - before).as_millis() as u64,
            guest_roundtrip_ms: (received - dispatch).as_millis() as u64,
            postcheck_ms: received.elapsed().as_millis() as u64,
        });
        Ok(output)
    }
}
