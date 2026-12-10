"""Run inside a rollout guest. Arguments are supplied by the Knight daemon."""
import base64
import os
import secrets
import stat
import sys

LIMIT = 48 * 1024


def transfer(op, path, data=None):
    parts = path.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError("expected a relative workspace path")
    flags = os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY
    parent = os.open("/workspace", flags)
    try:
        for part in parts[:-1]:
            child = os.open(part, flags, dir_fd=parent)
            os.close(parent)
            parent = child
        name = parts[-1]
        if op == "read":
            fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=parent)
            with os.fdopen(fd, "rb") as stream:
                if not stat.S_ISREG(os.fstat(fd).st_mode):
                    raise ValueError("expected a regular file")
                content = stream.read(LIMIT + 1)
                if len(content) > LIMIT:
                    raise ValueError("file exceeds 48 KiB")
            sys.stdout.buffer.write(base64.b64encode(content))
        elif op == "write":
            content = base64.b64decode(data, validate=True)
            if len(content) > LIMIT:
                raise ValueError("file exceeds 48 KiB")
            temp = ".knight-" + secrets.token_hex(16)
            fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=parent)
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(content)
                os.replace(temp, name, src_dir_fd=parent, dst_dir_fd=parent)
            except BaseException:
                os.unlink(temp, dir_fd=parent)
                raise
        else:
            raise ValueError("unknown file operation")
    finally:
        os.close(parent)


if __name__ == "__main__":
    try:
        transfer(*sys.argv[1:])
    except (OSError, ValueError) as error:
        sys.exit(str(error))
