"""Knight command runner for Linux guests. Run with python3 -IB."""
import errno
import json
import os
import selectors
import socket
import subprocess
import sys
import time

LIMIT = 65536


def run(request):
    if request == {"ping": True}:
        if not os.access("/workspace", os.W_OK | os.X_OK):
            raise RuntimeError("workspace is unavailable")
        return {"ready": True}
    buffers = {"stdout": bytearray(), "stderr": bytearray()}
    truncated = {"stdout": False, "stderr": False}
    deadline = time.monotonic() + request["timeout"]
    try:
        proc = subprocess.Popen(request["argv"], cwd="/workspace", stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except OSError as exc:
        if exc.errno not in (errno.ENOENT, errno.EACCES, errno.ENOEXEC, errno.ENOTDIR):
            raise
        return {"exit_code": 127 if exc.errno in (errno.ENOENT, errno.ENOTDIR) else 126,
                "stdout": "", "stderr": str(exc), "stdout_truncated": False, "stderr_truncated": False}
    with selectors.DefaultSelector() as selector, proc.stdout, proc.stderr:
        selector.register(proc.stdout, selectors.EVENT_READ, "stdout")
        selector.register(proc.stderr, selectors.EVENT_READ, "stderr")
        while selector.get_map():
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("command deadline exceeded")
            for key, _ in selector.select(left):
                data = os.read(key.fd, 32768)
                if not data:
                    selector.unregister(key.fd)
                    continue
                buf = buffers[key.data]
                keep = min(len(data), LIMIT - len(buf))
                buf.extend(data[:keep])
                truncated[key.data] |= keep < len(data)
        code = proc.wait(timeout=max(0, deadline - time.monotonic()))
    return {"stdout": buffers["stdout"].decode(errors="replace"),
            "stderr": buffers["stderr"].decode(errors="replace"),
            "stdout_truncated": truncated["stdout"], "stderr_truncated": truncated["stderr"],
            "exit_code": code}


def response(request):
    try:
        start = time.monotonic()
        result = run(request)
        if "exit_code" in result:
            result["guest_elapsed_ms"] = round(1000 * (time.monotonic() - start))
        return result
    except (TimeoutError, subprocess.TimeoutExpired) as exc:
        return {"error": str(exc), "reason_code": "deadline_exceeded"}
    except Exception as exc:
        return {"error": str(exc)}


def serve():
    if os.getuid() == 0:
        raise RuntimeError("run the guest agent as the unprivileged rollout user")
    with socket.socket(socket.AF_VSOCK, socket.SOCK_STREAM) as listener:
        listener.bind((socket.VMADDR_CID_ANY, 7401))
        listener.listen(4)
        while True:
            conn, address = listener.accept()
            with conn:
                if address[0] != socket.VMADDR_CID_HOST:
                    continue
                conn.settimeout(5)
                try:
                    with conn.makefile("rb") as reader:
                        line = reader.readline(262145)
                    if len(line) > 262144 or not line.endswith(b"\n"):
                        continue
                    reply = response(json.loads(line))
                    conn.sendall(json.dumps(reply).encode() + b"\n")
                except (OSError, ValueError):
                    continue


if __name__ == "__main__":
    if len(sys.argv) == 1:
        serve()
    elif sys.argv[1:] == ["--ping"]:
        print(json.dumps(response({"ping": True})))
    elif sys.argv[1] == "--exec":
        print(json.dumps(response({"timeout": int(sys.argv[2]), "argv": sys.argv[3:]})))
    else:
        sys.exit("unexpected guest agent arguments")
