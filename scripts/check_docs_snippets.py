#!/usr/bin/env python3
"""Run the first-run documentation, in source order, against a local binary."""
import argparse
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import tempfile

PAGES = (
    "README.md",
    "docs/getting-started/installation.md",
    "docs/getting-started/quickstart.md",
    "docs/getting-started/authentication.md",
)


def commands(page):
    lines = page.read_text(encoding="utf-8").splitlines()
    scripts = []
    cursor = 0
    while cursor < len(lines):
        match = re.fullmatch(r"(`{3,}|~{3,})(.*)", lines[cursor].strip())
        cursor += 1
        if not match:
            continue
        start = cursor
        fence, language = match.groups()
        marker = lines[start - 2].strip() if start >= 2 else ""
        while cursor < len(lines) and lines[cursor].strip() != fence:
            cursor += 1
        if cursor == len(lines):
            raise ValueError(f"{page}:{start}: missing closing fence")
        block = "\n".join(lines[start:cursor])
        cursor += 1
        if marker == "<!-- illustrative -->":
            continue
        if marker != "<!-- test -->":
            raise ValueError(f"{page}:{start}: expected <!-- test --> or <!-- illustrative -->")
        if language.strip() not in {"sh", "bash", "shell"} or not block.strip():
            raise ValueError(f"{page}:{start}: expected a nonempty shell test")
        scripts.append(f"# {page}:{start}\n{block}\n")
    if not scripts:
        raise ValueError(f"{page}: no executable examples")
    return scripts


def run(page, binary):
    blocks = commands(page)
    # Fail before a pasted command can contact an unrelated local service.
    ports = {int(p) for block in blocks for p in re.findall(r"127\.0\.0\.1:(\d+)", block)}
    for port in sorted(ports):
        with socket.socket() as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("127.0.0.1", port))
    with tempfile.TemporaryDirectory(prefix="trajectdb-docs-") as directory:
        root = Path(directory)
        bindir = root / "target/debug"
        bindir.mkdir(parents=True)
        (bindir / "trajectdb").symlink_to(binary)
        script = root / "example.sh"
        script.write_text("set -euo pipefail\n" + "\n".join(blocks))
        env = {"PATH": f"{bindir}:{os.environ['PATH']}", "HOME": directory,
               "TMPDIR": directory, "LC_ALL": "C"}
        print(f"{page}: running {len(blocks)} examples", flush=True)
        process = subprocess.Popen(
            ["bash", str(script)], cwd=root, env=env, start_new_session=True,
            stdin=subprocess.DEVNULL,
        )
        try:
            if process.wait(timeout=90):
                raise SystemExit(f"{page}: examples exited {process.returncode}")
        finally:
            # A failed assertion or timeout must not leave a listener behind.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("pages", nargs="*", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    for page in args.pages or map(Path, PAGES):
        run(page, binary)
