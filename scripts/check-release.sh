#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

cargo test --locked --all-targets
python3 -m unittest discover -s tests/python
cargo package --locked "$@"
metadata=$(cargo metadata --no-deps --locked --format-version 1)
target=$(printf '%s' "$metadata" | python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')
version=$(printf '%s' "$metadata" | python3 -c 'import json, sys; print(json.load(sys.stdin)["packages"][0]["version"])')
package="knight-$version"
archive="$target/package/$package.crate"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
tar -xzf "$archive" -C "$work"

python3 - "$work/$package" <<'PY'
from pathlib import Path
import subprocess
import sys

root = Path(sys.argv[1])
files = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()}
required = {"Cargo.toml", "Cargo.lock", "LICENSE", "README.md", "src/main.rs",
            "src/bin/knight-queue.rs", "guest/agent.py", "guest/workspace.py", "guest/knight-agent.service",
            "python/knight.py", "python/pyproject.toml", "tests/queue.rs"}
extra = {p for p in files - required - {"Cargo.toml.orig", ".cargo_vcs_info.json"}
         if not (p.startswith("src/") and p.endswith(".rs"))}
if required - files or extra:
    raise SystemExit(f"Archive missing {sorted(required - files)} or has unexpected files {sorted(extra)}")
public_paths = subprocess.check_output(
    ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"]
).decode().split("\0")
private = [p for p in public_paths if p.startswith("docs/") or p == "GUIDE.md"]
if private:
    raise SystemExit(f"Internal documents visible to Git: {private}")
PY

# Crate archives normalize mtimes. A shared target can reuse a previous binary
# when checking two candidates that have the same package name and version.
cargo install --locked --path "$work/$package" --root "$work/install" --target-dir "$work/build"
for binary in knight knight-queue; do
    test "$("$work/install/bin/$binary" --version)" = "$binary $version"
    "$work/install/bin/$binary" --help >/dev/null
done
if [ "${KNIGHT_DOCKER_SMOKE:-0}" = 1 ] || [ "${KNIGHT_NATIVE_SMOKE:-0}" = 1 ]; then
    # Run the checkout's smoke test against the archived client and installed daemon.
    mkdir -p "$work/$package/tests"
    cp tests/rollout_smoke.py "$work/$package/tests/"
    if [ "${KNIGHT_DOCKER_SMOKE:-0}" = 1 ]; then
        python3 "$work/$package/tests/rollout_smoke.py" --binary "$work/install/bin/knight"
    fi
    if [ "${KNIGHT_NATIVE_SMOKE:-0}" = 1 ]; then
        python3 "$work/$package/tests/rollout_smoke.py" --binary "$work/install/bin/knight" --transport native
    fi
fi
printf 'Verified %s\n' "$archive"
