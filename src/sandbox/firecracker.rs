//! Opt-in local Firecracker lifecycle. Guest readiness and execution use a private per-VM vsock.
//! Runtime process identity is the private, per-sandbox API socket argument.
use super::{
    model::{Execute, Output, Sandbox, Template},
    runtime::{Runtime, RuntimeError, RuntimeResult as Result, WIRE_LIMIT, decode},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::{
            fs::{FileTypeExt, PermissionsExt},
            net::UnixStream,
        },
    },
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub kernel: PathBuf,
    pub rootfs: PathBuf,
    pub boot_args: String,
    pub vcpus: u8,
    pub memory_mib: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub executable: PathBuf,
    pub state_dir: PathBuf,
    pub profiles: BTreeMap<String, Profile>,
}

pub struct Firecracker {
    config: Config,
    _lock: File,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
struct Owner {
    sandbox_id: String,
    profile: Profile,
}

impl Firecracker {
    pub fn open(path: &str) -> Result<Self> {
        let config: Config =
            serde_json::from_slice(&fs::read(path).map_err(error)?).map_err(error)?;
        config.validate()?;
        fs::create_dir_all(&config.state_dir).map_err(error)?;
        fs::set_permissions(&config.state_dir, fs::Permissions::from_mode(0o700)).map_err(error)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(config.state_dir.join(".lock"))
            .map_err(error)?;
        lock.try_lock()
            .map_err(|e| format!("microVM state directory already owned: {e}"))?;
        Ok(Self {
            config,
            _lock: lock,
        })
    }
    pub fn admission(&self, profile: &str) -> Result<()> {
        let profile = self
            .config
            .profiles
            .get(profile)
            .ok_or("unknown microVM profile")?;
        validate_artifact(&self.config.executable)?;
        let permissions = fs::metadata(&self.config.executable)
            .map_err(error)?
            .permissions()
            .mode();
        if permissions & 0o111 == 0 {
            return Err("Firecracker executable lacks execute permission".into());
        }
        validate_artifact(&profile.kernel)?;
        validate_artifact(&profile.rootfs)?;
        kvm_preflight()
    }
    pub(super) fn validate_profile(backend: Option<&Self>, profile: &str) -> Result<()> {
        if backend.is_some_and(|fc| fc.config.profiles.contains_key(profile)) {
            return Ok(());
        }
        Err(format!("missing Firecracker profile {profile}").into())
    }

    pub(super) fn capabilities(backend: Option<&Self>) -> Value {
        json!({"guest_exec":true,"configured":backend.is_some(),"kvm_accessible":kvm_preflight().is_ok(),"experimental":true})
    }
    fn directory(&self, s: &Sandbox) -> Result<PathBuf> {
        if s.id.len() != 32 || !s.id.bytes().all(|c| c.is_ascii_hexdigit()) {
            return Err("invalid microVM sandbox identity".into());
        }
        let dir = self.config.state_dir.join(&s.id);
        if dir.join("api.sock").as_os_str().len() > 100 {
            return Err("microVM state directory too long for Unix socket path".into());
        }
        Ok(dir)
    }
    fn owner(&self, s: &Sandbox) -> Result<Owner> {
        let Template::Firecracker { profile } = &s.runtime else {
            return Err("invalid microVM template".into());
        };
        Ok(Owner {
            sandbox_id: s.id.clone(),
            profile: self
                .config
                .profiles
                .get(profile)
                .ok_or("unknown microVM profile")?
                .clone(),
        })
    }
    fn prepare(&self, s: &Sandbox, dir: &Path) -> Result<Owner> {
        let owner = self.owner(s)?;
        fs::create_dir_all(dir).map_err(error)?;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).map_err(error)?;
        let marker = dir.join("owner.json");
        if marker.exists() {
            let actual: Owner =
                serde_json::from_slice(&fs::read(marker).map_err(error)?).map_err(error)?;
            if actual != owner {
                return Err(
                    "microVM owner/profile changed; refusing to adopt existing environment".into(),
                );
            }
        } else {
            atomic_write(
                dir,
                "owner.json",
                &serde_json::to_vec(&owner).map_err(error)?,
            )?;
        }
        Ok(owner)
    }
    fn verify_owner(&self, s: &Sandbox, dir: &Path) -> Result<()> {
        let owner: Owner =
            serde_json::from_slice(&fs::read(dir.join("owner.json")).map_err(error)?)
                .map_err(error)?;
        if owner.sandbox_id != s.id {
            return Err("microVM ownership mismatch; refusing deletion".into());
        }
        Ok(())
    }
}

impl Config {
    fn validate(&self) -> Result<()> {
        if !self.executable.is_absolute() || !self.state_dir.is_absolute() {
            return Err("Firecracker executable and state_dir must be absolute paths".into());
        }
        for profile in self.profiles.values() {
            if !profile.kernel.is_absolute()
                || !profile.rootfs.is_absolute()
                || profile.vcpus == 0
                || profile.vcpus > 32
                || !(128..=65536).contains(&profile.memory_mib)
                || profile.boot_args.len() > 4096
                || profile.boot_args.contains('\0')
            {
                return Err("microVM profile requires absolute artifacts, 1..32 vCPUs, 128..65536 MiB, and bounded boot arguments".into());
            }
        }
        Ok(())
    }
}

fn validate_artifact(path: &Path) -> Result<()> {
    if !fs::metadata(path)
        .map_err(|e| format!("{}: {e}", path.display()))?
        .is_file()
    {
        return Err(format!("{} must be a regular file", path.display()).into());
    }
    File::open(path).map_err(error)?;
    Ok(())
}

pub fn kvm_preflight() -> Result<()> {
    let kvm = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/kvm")
        .map_err(|e| format!("microVM host unavailable: need read/write /dev/kvm: {e}"))?;
    if !kvm.metadata().map_err(error)?.file_type().is_char_device() {
        return Err("/dev/kvm is not a character device".into());
    }
    // KVM_GET_API_VERSION only queries the API; it does not create a VM.
    let version = unsafe { libc::ioctl(kvm.as_raw_fd(), 0xAE00) };
    if version != 12 {
        return Err(format!("unsupported KVM API version {version}, expected 12").into());
    }
    Ok(())
}

impl Runtime for Firecracker {
    fn ensure_running(&self, s: &Sandbox) -> Result<String> {
        let dir = self.directory(s)?;
        let socket = dir.join("api.sock");
        let processes = matching_processes(&socket)?;
        if processes.len() > 1 {
            return Err("multiple processes claim microVM socket; refusing reconciliation".into());
        }
        if processes.is_empty() && (s.incarnation.is_some() || dir.join("start-requested").exists())
        {
            return Err("microVM execution was lost; create a new sandbox key".into());
        }
        let owner = self.prepare(s, &dir)?;
        if processes.is_empty() {
            let Template::Firecracker { profile } = &s.runtime else {
                return Err("invalid microVM template".into());
            };
            self.admission(profile)?;
            // rootfs is private to one VM. A failed copy is never published as ready.
            let disk = dir.join("rootfs.ext4");
            if !disk.exists() {
                fs::copy(&owner.profile.rootfs, dir.join("rootfs.tmp")).map_err(error)?;
                File::open(dir.join("rootfs.tmp"))
                    .map_err(error)?
                    .sync_all()
                    .map_err(error)?;
                fs::rename(dir.join("rootfs.tmp"), &disk).map_err(error)?;
                File::open(&dir).map_err(error)?.sync_all().map_err(error)?;
            }
            if socket.exists() {
                fs::remove_file(&socket).map_err(error)?;
            }
            let mut child = Command::new(&self.config.executable)
                .arg("--api-sock")
                .arg(&socket)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .map_err(error)?;
            // On restart, /proc command identity recovers even a crash immediately after spawn.
            // Reap children on normal exit without making VM lifetime depend on this thread.
            thread::spawn(move || {
                let _ = child.wait();
            });
        }
        let deadline = Instant::now() + Duration::from_secs(3);
        let state = loop {
            match api(&socket, "GET", "/", None) {
                Ok(value) => break value,
                Err(e) if Instant::now() >= deadline => return Err(e),
                Err(_) => thread::sleep(Duration::from_millis(25)),
            }
        };
        if state["state"] == "Running" {
            return guest_ready(&dir).map(|()| s.id.clone());
        }
        if s.incarnation.is_some() {
            return Err("microVM is no longer running; refusing implicit reset".into());
        }
        if dir.join("start-requested").exists() {
            return Err(
                "microVM start outcome is uncertain; refusing to replay InstanceStart".into(),
            );
        }
        if state["state"] != "Not started" {
            return Err(format!("unexpected Firecracker state: {state}").into());
        }
        configure(&socket, &owner.profile, &dir.join("rootfs.ext4"), || {
            atomic_write(
                &dir,
                "start-requested",
                b"start intent persisted before InstanceStart",
            )
        })?;
        if api(&socket, "GET", "/", None)?["state"] != "Running" {
            return Err("Firecracker did not report Running after InstanceStart".into());
        }
        guest_ready(&dir).map(|()| s.id.clone())
    }
    fn delete(&self, s: &Sandbox) -> Result<()> {
        let dir = self.directory(s)?;
        let socket = dir.join("api.sock");
        let processes = matching_processes(&socket)?;
        if !dir.exists() {
            return if processes.is_empty() {
                Ok(())
            } else {
                Err("microVM process exists but its ownership directory is missing".into())
            };
        }
        self.verify_owner(s, &dir)?;
        if processes.len() > 1 {
            return Err(
                "multiple processes claim microVM socket; operator inspection required".into(),
            );
        }
        for pid in processes {
            terminate_owned(pid, &socket)?;
        }
        let deadline = Instant::now() + Duration::from_secs(3);
        while !matching_processes(&socket)?.is_empty() {
            if Instant::now() >= deadline {
                return Err(RuntimeError::host_deadline(
                    "microVM process has not exited; deletion not confirmed",
                ));
            }
            thread::sleep(Duration::from_millis(25));
        }
        fs::remove_dir_all(dir).map_err(error)?;
        Ok(())
    }
    fn execute(&self, s: &Sandbox, spec: &Execute) -> Result<Output> {
        let bytes = guest_request(
            &self.directory(s)?,
            json!({"argv":spec.argv,"timeout":spec.timeout}),
            Duration::from_secs(u64::from(spec.timeout)),
        )?;
        decode(&bytes)
    }
}

fn guest_io_error(e: std::io::Error) -> RuntimeError {
    match e.kind() {
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock => {
            RuntimeError::host_deadline(format!("guest transport: {e}"))
        }
        _ => error(e),
    }
}

// Firecracker acknowledges CONNECT before the guest's newline-delimited JSON.
fn guest_request(dir: &Path, request: Value, timeout: Duration) -> Result<Vec<u8>> {
    use std::io::{BufRead, BufReader};
    let deadline = Instant::now() + timeout;
    let stream = UnixStream::connect(dir.join("guest.sock")).map_err(guest_io_error)?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(guest_io_error)?;
    let mut reader = BufReader::new(stream);
    fn line(
        reader: &mut BufReader<UnixStream>,
        deadline: Instant,
        limit: usize,
    ) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        loop {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .filter(|t| !t.is_zero())
                .ok_or_else(|| RuntimeError::host_deadline("guest response deadline exceeded"))?;
            reader
                .get_ref()
                .set_read_timeout(Some(remaining))
                .map_err(guest_io_error)?;
            let chunk = reader.fill_buf().map_err(guest_io_error)?;
            if chunk.is_empty() {
                return Err("guest disconnected before response".into());
            }
            let end = chunk.iter().position(|b| *b == b'\n');
            let n = end.map_or(chunk.len(), |i| i + 1);
            if bytes.len() + n > limit {
                return Err("guest response too large".into());
            }
            bytes.extend_from_slice(&chunk[..n]);
            reader.consume(n);
            if end.is_some() {
                return Ok(bytes);
            }
        }
    }
    reader
        .get_mut()
        .write_all(b"CONNECT 7401\n")
        .map_err(guest_io_error)?;
    let ack = line(&mut reader, deadline, 64)?;
    if !ack.starts_with(b"OK ") {
        return Err("guest vsock listener unavailable".into());
    }
    writeln!(reader.get_mut(), "{request}").map_err(guest_io_error)?;
    line(&mut reader, deadline, WIRE_LIMIT)
}

fn guest_ready(dir: &Path) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let result = guest_request(dir, json!({"ping":true}), Duration::from_secs(1))
            .and_then(|bytes| decode::<Value>(&bytes));
        match result {
            Ok(v) if v == json!({"ready":true}) => return Ok(()),
            error if Instant::now() >= deadline => {
                return Err(RuntimeError::host_deadline(format!(
                    "guest readiness deadline exceeded: {error:?}"
                )));
            }
            _ => thread::sleep(Duration::from_millis(100)),
        }
    }
}

fn atomic_write(dir: &Path, name: &str, bytes: &[u8]) -> Result<()> {
    let temp = dir.join(format!("{name}.tmp"));
    let mut file = File::create(&temp).map_err(error)?;
    file.write_all(bytes).map_err(error)?;
    file.sync_all().map_err(error)?;
    fs::rename(temp, dir.join(name)).map_err(error)?;
    File::open(dir).map_err(error)?.sync_all().map_err(error)
}

fn owns_process(pid: u32, socket: &Path) -> Result<bool> {
    let cmdline = match fs::read(format!("/proc/{pid}/cmdline")) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(format!("cannot establish process {pid} ownership: {e}").into()),
    };
    let args: Vec<&[u8]> = cmdline.split(|byte| *byte == 0).collect();
    Ok(args
        .windows(2)
        .any(|pair| pair[0] == b"--api-sock" && pair[1] == socket.as_os_str().as_encoded_bytes()))
}

fn matching_processes(socket: &Path) -> Result<Vec<u32>> {
    let mut matches = Vec::new();
    for entry in fs::read_dir("/proc").map_err(error)? {
        let entry = entry.map_err(error)?;
        if let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|s| s.parse::<u32>().ok())
            && owns_process(pid, socket)?
        {
            matches.push(pid);
        }
    }
    Ok(matches)
}

fn terminate_owned(pid: u32, socket: &Path) -> Result<()> {
    // pidfd binds the signal to this process, preventing PID-reuse races.
    let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    if raw < 0 {
        let e = std::io::Error::last_os_error();
        if e.raw_os_error() == Some(libc::ESRCH) {
            return Ok(());
        }
        return Err(format!("pidfd_open requires Linux 5.3+: {e}").into());
    }
    let fd = unsafe { OwnedFd::from_raw_fd(raw as i32) };
    if !owns_process(pid, socket)? {
        return Err("microVM process identity changed; refusing signal".into());
    }
    let result = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            fd.as_raw_fd(),
            libc::SIGKILL,
            std::ptr::null::<libc::siginfo_t>(),
            0,
        )
    };
    if result < 0 {
        let e = std::io::Error::last_os_error();
        if e.raw_os_error() != Some(libc::ESRCH) {
            return Err(error(e));
        }
    }
    Ok(())
}

fn configure(
    socket: &Path,
    profile: &Profile,
    disk: &Path,
    persist_start: impl FnOnce() -> Result<()>,
) -> Result<()> {
    api(
        socket,
        "PUT",
        "/machine-config",
        Some(json!({"vcpu_count":profile.vcpus,"mem_size_mib":profile.memory_mib})),
    )?;
    api(
        socket,
        "PUT",
        "/boot-source",
        Some(json!({"kernel_image_path":profile.kernel,"boot_args":profile.boot_args})),
    )?;
    api(
        socket,
        "PUT",
        "/drives/rootfs",
        Some(
            json!({"drive_id":"rootfs","path_on_host":disk,"is_root_device":true,"is_read_only":false}),
        ),
    )?;
    api(
        socket,
        "PUT",
        "/vsock",
        Some(json!({"guest_cid":3,"uds_path":disk.with_file_name("guest.sock")})),
    )?;
    persist_start()?;
    api(
        socket,
        "PUT",
        "/actions",
        Some(json!({"action_type":"InstanceStart"})),
    )?;
    Ok(())
}

fn api(socket: &Path, method: &str, path: &str, body: Option<Value>) -> Result<Value> {
    let mut stream = UnixStream::connect(socket).map_err(error)?;
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .map_err(error)?;
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .map_err(error)?;
    let body = body.map(|v| v.to_string()).unwrap_or_default();
    write!(stream, "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).map_err(error)?;
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n\r\n") {
        if header.len() >= 8192 {
            return Err("Firecracker HTTP headers exceed 8 KiB".into());
        }
        let mut byte = [0];
        stream.read_exact(&mut byte).map_err(error)?;
        header.push(byte[0]);
    }
    let text = std::str::from_utf8(&header).map_err(error)?;
    let status: u16 = text
        .lines()
        .next()
        .and_then(|s| s.split_whitespace().nth(1))
        .ok_or("missing Firecracker HTTP status")?
        .parse()
        .map_err(error)?;
    let length = text
        .lines()
        .find_map(|line| {
            line.split_once(':')
                .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        })
        .map(|(_, v)| v.trim().parse::<usize>())
        .transpose()
        .map_err(error)?
        .unwrap_or(0);
    if length > 65536 {
        return Err("Firecracker response exceeds 64 KiB".into());
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).map_err(error)?;
    if !(200..300).contains(&status) {
        return Err(format!(
            "Firecracker HTTP {status}: {}",
            String::from_utf8_lossy(&body)
        )
        .into());
    }
    if body.is_empty() {
        Ok(Value::Null)
    } else {
        serde_json::from_slice(&body).map_err(error)
    }
}
fn error(e: impl std::fmt::Display) -> RuntimeError {
    e.to_string().into()
}

#[cfg(test)]
mod tests;
