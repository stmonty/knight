use super::*;
use std::{
    os::unix::net::UnixListener,
    sync::atomic::{AtomicUsize, Ordering},
};

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "sfc-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
fn profile() -> Profile {
    Profile {
        kernel: "/kernel".into(),
        rootfs: "/base.ext4".into(),
        boot_args: "console=ttyS0 reboot=k panic=1 pci=off".into(),
        vcpus: 2,
        memory_mib: 512,
    }
}
fn request(stream: &mut UnixStream) -> (String, Value) {
    let mut headers = Vec::new();
    while !headers.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte).unwrap();
        headers.push(byte[0]);
    }
    let header = String::from_utf8(headers).unwrap();
    let length: usize = header
        .lines()
        .find_map(|s| s.strip_prefix("Content-Length: "))
        .unwrap()
        .parse()
        .unwrap();
    let mut body = vec![0; length];
    stream.read_exact(&mut body).unwrap();
    (
        header.lines().next().unwrap().into(),
        if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&body).unwrap()
        },
    )
}

#[test]
fn boot_protocol_configures_resources_artifacts_then_starts() {
    let fixture = Fixture::new();
    let socket = fixture.0.join("api.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let server = thread::spawn(move || {
        let expected = [
            "PUT /machine-config HTTP/1.1",
            "PUT /boot-source HTTP/1.1",
            "PUT /drives/rootfs HTTP/1.1",
            "PUT /vsock HTTP/1.1",
            "PUT /actions HTTP/1.1",
        ];
        let mut bodies = Vec::new();
        for method in expected {
            let (mut stream, _) = listener.accept().unwrap();
            let (actual, body) = request(&mut stream);
            assert_eq!(actual, method);
            bodies.push(body);
            stream
                .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
                .unwrap();
        }
        bodies
    });
    configure(
        &socket,
        &profile(),
        Path::new("/private/rootfs.ext4"),
        || Ok(()),
    )
    .unwrap();
    let bodies = server.join().unwrap();
    assert_eq!(bodies[0], json!({"vcpu_count":2,"mem_size_mib":512}));
    assert_eq!(bodies[1]["kernel_image_path"], "/kernel");
    assert_eq!(bodies[2]["path_on_host"], "/private/rootfs.ext4");
    assert_eq!(bodies[2]["is_root_device"], true);
    assert_eq!(bodies[3]["uds_path"], "/private/guest.sock");
    assert_eq!(bodies[4]["action_type"], "InstanceStart");
}

#[test]
fn protocol_reports_errors_without_continuing_boot() {
    let fixture = Fixture::new();
    let socket = fixture.0.join("api.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = request(&mut stream);
        let body = r#"{"fault_message":"invalid memory size"}"#;
        write!(
            stream,
            "HTTP/1.1 400 Bad Request\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
    });
    let error = configure(&socket, &profile(), Path::new("/rootfs"), || Ok(())).unwrap_err();
    assert!(error.to_string().contains("400") && error.to_string().contains("invalid memory size"));
    server.join().unwrap();
}

#[test]
fn protocol_rejects_oversized_response_before_allocating_it() {
    let fixture = Fixture::new();
    let socket = fixture.0.join("api.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = request(&mut stream);
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 999999999\r\n\r\n")
            .unwrap();
    });
    assert!(
        api(&socket, "GET", "/", None)
            .unwrap_err()
            .to_string()
            .contains("64 KiB")
    );
    server.join().unwrap();
}

#[test]
fn process_with_wrong_socket_identity_is_never_signalled() {
    let fixture = Fixture::new();
    let err = terminate_owned(std::process::id(), &fixture.0.join("foreign.sock")).unwrap_err();
    assert!(err.to_string().contains("identity changed"));
}

#[test]
fn changed_profile_cannot_adopt_existing_environment_and_foreign_owner_cannot_delete() {
    let fixture = Fixture::new();
    let config = Config {
        executable: "/firecracker".into(),
        state_dir: fixture.0.clone(),
        profiles: BTreeMap::from([("test".into(), profile())]),
    };
    let lock = File::create(fixture.0.join(".lock")).unwrap();
    let backend = Firecracker {
        config,
        _lock: lock,
    };
    let s = Sandbox {
        id: "a".repeat(32),
        spec: crate::sandbox::model::Create {
            attempt_id: "test".into(),
            template: "test".into(),
            ttl: 60,
        },
        runtime: Template::Firecracker {
            profile: "test".into(),
        },
        expires_at_ms: 60_000,
        admitted_at_ms: None,
        ready_at_ms: None,
        reason_code: None,
        deadline_origin: None,
        verdict: None,
        state: crate::sandbox::model::State::Pending,
        incarnation: None,
        error: None,
    };
    let dir = backend.directory(&s).unwrap();
    backend.prepare(&s, &dir).unwrap();
    let mut wrong = backend.owner(&s).unwrap();
    wrong.profile.memory_mib = 1024;
    atomic_write(&dir, "owner.json", &serde_json::to_vec(&wrong).unwrap()).unwrap();
    assert!(backend.prepare(&s, &dir).is_err());
    wrong.sandbox_id = "b".repeat(32);
    atomic_write(&dir, "owner.json", &serde_json::to_vec(&wrong).unwrap()).unwrap();
    assert!(
        backend
            .delete(&s)
            .unwrap_err()
            .to_string()
            .contains("ownership mismatch")
    );
    assert!(dir.exists());
}

#[test]
fn rejects_relative_artifacts_and_invalid_resources() {
    let mut config = Config {
        executable: "/firecracker".into(),
        state_dir: "/state".into(),
        profiles: BTreeMap::from([("test".into(), profile())]),
    };
    config.validate().unwrap();
    config.profiles.get_mut("test").unwrap().kernel = "relative".into();
    assert!(config.validate().is_err());
    config.profiles.get_mut("test").unwrap().kernel = "/kernel".into();
    config.profiles.get_mut("test").unwrap().vcpus = 0;
    assert!(config.validate().is_err());
}

#[test]
fn ambiguous_start_with_missing_process_never_respawns() {
    let fixture = Fixture::new();
    let backend = Firecracker {
        config: Config {
            executable: "/must-not-execute".into(),
            state_dir: fixture.0.clone(),
            profiles: BTreeMap::from([("test".into(), profile())]),
        },
        _lock: File::create(fixture.0.join(".lock")).unwrap(),
    };
    let sandbox = Sandbox {
        id: "c".repeat(32),
        spec: crate::sandbox::model::Create {
            attempt_id: "ambiguous".into(),
            template: "test".into(),
            ttl: 60,
        },
        runtime: Template::Firecracker {
            profile: "test".into(),
        },
        expires_at_ms: 60_000,
        admitted_at_ms: None,
        ready_at_ms: None,
        reason_code: None,
        deadline_origin: None,
        verdict: None,
        state: crate::sandbox::model::State::Pending,
        incarnation: None,
        error: None,
    };
    let dir = backend.directory(&sandbox).unwrap();
    backend.prepare(&sandbox, &dir).unwrap();
    atomic_write(&dir, "start-requested", b"1").unwrap();
    for _ in 0..2 {
        assert!(
            backend
                .ensure_running(&sandbox)
                .unwrap_err()
                .to_string()
                .contains("execution was lost")
        );
    }
    assert!(dir.join("start-requested").exists());
}

#[test]
fn failure_to_persist_start_intent_prevents_start_command() {
    let fixture = Fixture::new();
    let socket = fixture.0.join("api.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let server = thread::spawn(move || {
        for _ in 0..4 {
            let (mut stream, _) = listener.accept().unwrap();
            let (line, _) = request(&mut stream);
            assert!(!line.contains("/actions"));
            stream
                .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
                .unwrap();
        }
    });
    let err = configure(&socket, &profile(), Path::new("/rootfs"), || {
        Err("disk full".into())
    })
    .unwrap_err();
    assert_eq!(err.to_string(), "disk full");
    server.join().unwrap();
}

#[test]
fn guest_connection_waits_for_ack_and_preserves_the_exit_result() {
    use std::io::{BufRead, BufReader};
    let fixture = Fixture::new();
    let listener = UnixListener::bind(fixture.0.join("guest.sock")).unwrap();
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut conn = BufReader::new(stream);
        let mut line = String::new();
        conn.read_line(&mut line).unwrap();
        assert_eq!(line, "CONNECT 7401\n");
        conn.get_mut().write_all(b"OK 12345\n").unwrap();
        line.clear();
        conn.read_line(&mut line).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&line).unwrap(),
            json!({"argv":["false"],"timeout":1})
        );
        writeln!(conn.get_mut(),"{}",json!({"exit_code":1,"stdout":"","stderr":"failure","stdout_truncated":false,"stderr_truncated":false})).unwrap();
    });
    let bytes = guest_request(
        &fixture.0,
        json!({"argv":["false"],"timeout":1}),
        Duration::from_secs(1),
    )
    .unwrap();
    let out: Output = decode(&bytes).unwrap();
    assert_eq!(out.exit_code, 1);
    assert_eq!(out.stderr, "failure");
    server.join().unwrap();
}
