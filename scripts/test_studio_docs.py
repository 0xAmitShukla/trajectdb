"""Exercise the Studio and WASM docs offline with TrajectDB, curl, Node/npm and Chrome."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import socket
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
BINARY = Path(os.environ.get("TRAJECTDB_BIN", ROOT / "target/release/trajectdb")).resolve()
CHROME = os.environ.get("CHROME_BIN") or shutil.which("google-chrome") or shutil.which("chromium")


def snippets(path, language="bash"):
    return re.findall(r"^```" + language + r"\n(.*?)\n```$", (ROOT / path).read_text(), re.M | re.S)


def run(command, cwd, env):
    return subprocess.check_output(["bash", "-ec", command], cwd=cwd, env=env, text=True, timeout=60)


def wait_until(proc, check, description):
    for _ in range(200):
        if proc.poll() is not None:
            raise RuntimeError(f"{description} process exited with {proc.returncode}")
        if check():
            return
        time.sleep(0.1)
    raise TimeoutError(description)


@contextmanager
def service(command, cwd, env, url=None, log=subprocess.DEVNULL):
    # Keep all browser state local to the test. Never print the Studio launch URL.
    args = ["bash", "-ec", command] if isinstance(command, str) else command
    proc = subprocess.Popen(args, env=env, cwd=cwd, stdout=subprocess.DEVNULL,
                            stderr=log, start_new_session=True)
    try:
        if url:
            def ready():
                result = subprocess.run(["curl", "--max-time", "1", "-fs", url], env=env,
                                        stdout=subprocess.DEVNULL)
                return result.returncode == 0
            wait_until(proc, ready, url)
        yield proc
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGTERM)
        proc.wait(timeout=10)


def wasm_examples(work, env):
    release, checkout, query, browser, verify, rebuild = snippets("docs/playground.md")
    # Reproduce the flat release layout without needing GitHub access or a registry.
    archive = work / "trajectdb-wasm-local.tar.gz"
    subprocess.run(["tar", "-czf", archive, "-C", ROOT / "sdk/wasm", "trajectdb.wasm",
                    "trajectdb_wasm.mjs", "trajectdb_wasm.d.ts", "package.json"], check=True, env=env)
    checksum = work / (archive.name + ".sha256")
    checksum.write_text("0" * 64 + "  " + archive.name + "\n")
    bad = subprocess.run(["bash", "-ec", release], cwd=work, env=env, capture_output=True)
    assert bad.returncode and not (work / "wasm-sdk").exists()
    print("Rejected incorrect checksum before extraction")
    checksum.write_text(hashlib.sha256(archive.read_bytes()).hexdigest() + "  " + archive.name + "\n")
    print(run(release, work, env).strip())
    source = work / "source"
    source.mkdir()
    (source / "sdk").symlink_to(ROOT / "sdk", target_is_directory=True)
    run(checkout, source, env)
    for folder in (work, source):
        output = run(query, folder, env)
        assert '[["demo","local"]]' in output, output
        print(f"Nested Node module in {folder.name}: {output.strip().splitlines()[-1]}")
    example, = snippets("sdk/wasm/README.md")
    assert run(example, ROOT, env).strip() == '[["notes"]]'
    print(run(verify, ROOT, env).strip())
    # Rust compilation and Docker are separate from the offline smoke test.
    subprocess.run(["bash", "-n", "-c", rebuild], check=True)
    return browser


def studio_examples(work, env, browser, logs):
    guide = "docs/guides/trajectdb-studio.md"
    direct, install, launcher, docker, readonly, uninstall = snippets(guide)
    assert snippets("studio/README.md") == [direct, install, docker]
    subprocess.run(["bash", "-n", "-c", docker], check=True)
    assert install in (ROOT / "README.md").read_text()
    catalog, = snippets(guide, "sql")
    shutil.copytree(ROOT / "studio", work / "studio")
    index = work / "studio/index.html"
    sql = dict(re.findall(r"(demo_\w+): `([^`]+)`", index.read_text()))
    endpoint = "http://127.0.0.1:4318"

    def query(statement):
        body = subprocess.check_output(["curl", "-fsS", endpoint + "/api/v1/query", "-H",
                                        "Content-Type: application/json", "-d",
                                        json.dumps({"sql": statement})], env=env)
        print(f"{statement.splitlines()[0]} -> {len(body)} bytes")
        return body

    with service([BINARY, "serve", "--data", work / "data", "--workers", "2"],
                 work, env, endpoint + "/health"):
        assert 'value="demo_table"' in index.read_text()
        demo_sql = sql["demo_table"].replace(r"\n", "\n")
        for stmt in [s.strip() for s in demo_sql.split(";") if s.strip()]:
            rows = json.loads(query(stmt + ";"))["rows"]
        assert rows == [{"region": "eu-west", "orders": 1, "total_rev": 240},
                        {"region": "us-east", "orders": 2, "total_rev": 214.75}], rows
        body = query(catalog)
        assert len(body) > 512 and len(json.loads(body)["rows"]) == 20

        # Exercise the real browser editor and proxy, reporting only a success marker.
        original = index.read_text()
        with index.open("a") as out:
            out.write("""<script>
              const check = setInterval(() => {
                if (!document.querySelector('#conn-dot.ok')) return;
                clearInterval(check);
                document.querySelector('#sql-editor').value = """ + json.dumps(catalog) + """;
                document.querySelector('#btn-run-sql').click();
              }, 100);
              const grid = setInterval(() => {
                if (document.querySelectorAll('#res-main tr[data-row-idx]').length !== 20) return;
                clearInterval(grid);
                new Image().src = 'http://127.0.0.1:8050/studio-ok';
              }, 100);
            </script>""")
        with service(direct, work, dict(env, BROWSER=shlex.join(browser) + " %s")) as studio:
            wait_until(studio, lambda: "GET /studio-ok " in logs.read_text(), "Studio result grid")
        index.write_text(original)
        print("Studio rendered all 20 catalog rows via the local proxy")
        for cmd, port in [(install, 5050), (launcher, 5050), (readonly, 5051)]:
            with service(cmd, work, env, f"http://127.0.0.1:{port}/"):
                print(f"Studio started on {port}")
        profiles = work / ".trajectdb-studio"
        profiles.mkdir(exist_ok=True)
        (profiles / "example").touch()
        run(uninstall, work, env)
        assert not (work / ".local/bin/trajectdb-studio").exists()
        assert (profiles / "example").exists()
        purge, = snippets("docs/guides/studio-troubleshooting.md")
        run(purge, work, env)
        assert not profiles.exists()
        print("Uninstall and optional profile deletion passed in temporary HOME")


def main(work):
    # These are literal ports in the examples. Stop before sending a query if one is in use.
    for port in (4318, 5050, 5051, 8050):
        with socket.socket() as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("127.0.0.1", port))
    if not CHROME:
        raise RuntimeError("Set CHROME_BIN to a local Chrome or Chromium executable")
    env = {"HOME": str(work), "PATH": os.environ["PATH"], "BROWSER": "true %s", "TMPDIR": str(work)}
    browser = [CHROME, "--headless", "--disable-background-networking", "--disable-sync",
               "--no-first-run", "--no-default-browser-check", "--no-proxy-server",
               "--use-mock-keychain", "--password-store=basic", "--user-data-dir=" + str(work / "profile")]
    print(run("node -v && npm -v", work, env).strip())
    serve = wasm_examples(work, env)
    logs = work / "http.log"
    with logs.open("w") as out, service(serve, work, env, "http://127.0.0.1:8050/", out):
        # Observe the documented page after the asynchronous OPFS reopen finishes.
        sdk = work / "wasm-sdk"
        for marker in ("opfs-ok", "studio-ok"):
            (sdk / marker).touch()
        (sdk / "test.html").write_text("""<iframe src="reopen.html"></iframe>
          <script>
            const poll = setInterval(() => {
              const frame = document.querySelector('iframe').contentDocument;
              if (frame.querySelector('#result')?.textContent !== '[["browser","local"]]') return;
              clearInterval(poll);
              fetch('/opfs-ok');
            }, 100);
          </script>""")
        with service(browser + ["http://127.0.0.1:8050/test.html"], work, env) as chrome:
            wait_until(chrome, lambda: "GET /opfs-ok " in logs.read_text(), "OPFS round trip")
        print("Browser OPFS checkpoint and reopen passed")
        studio_examples(work, env, browser, logs)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="trajectdb-docs-") as directory:
        main(Path(directory))
