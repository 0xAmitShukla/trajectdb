import hashlib
import http.server
import os
import pathlib
import platform
import shutil
import socketserver
import subprocess
import tarfile
import tempfile
import threading
import unittest


REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def current_platform() -> str | None:
    system = platform.system()
    machine = platform.machine()
    return {
        ("Linux", "x86_64"): "linux-amd64",
        ("Linux", "aarch64"): "linux-arm64",
        ("Darwin", "arm64"): "darwin-arm64",
    }.get((system, machine))


class QuietHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format, *args):
        pass


class InstallerSecurityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = pathlib.Path(tempfile.mkdtemp(prefix="tdb_inst_test_"))
        self.serve_dir = self.tmpdir / "serve"
        self.serve_dir.mkdir()
        self.work_dir = self.tmpdir / "empty_cwd"
        self.work_dir.mkdir()

        handler = lambda *args, **kwargs: QuietHandler(*args, directory=str(self.serve_dir), **kwargs)
        self.httpd = socketserver.TCPServer(("127.0.0.1", 0), handler)
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.base_url = f"http://127.0.0.1:{self.port}"

    def tearDown(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_studio_installer_rejects_tampered_server_py(self) -> None:
        honest_server = b"print('honest studio')\n"
        tampered_server = b"print('tampered studio')\n"
        honest_index = b"<html><body>studio</body></html>\n"

        (self.serve_dir / "server.py").write_bytes(tampered_server)
        (self.serve_dir / "index.html").write_bytes(honest_index)
        (self.serve_dir / "SHA256SUMS.txt").write_text(
            f"{sha256_bytes(honest_server)}  server.py\n"
            f"{sha256_bytes(honest_index)}  index.html\n",
            encoding="utf-8",
        )

        share_dir = self.tmpdir / "share"
        bin_dir = self.tmpdir / "bin"
        env = os.environ.copy()
        env["TRAJECTDB_STUDIO_RAW_URL"] = self.base_url
        env["TRAJECTDB_STUDIO_CHECKSUMS_URL"] = f"{self.base_url}/SHA256SUMS.txt"
        env["TRAJECTDB_STUDIO_SHARE_DIR"] = str(share_dir)
        env["TRAJECTDB_STUDIO_BIN_DIR"] = str(bin_dir)

        inst_copy = self.work_dir / "install.sh"
        shutil.copy2(REPO_ROOT / "studio" / "install.sh", inst_copy)
        proc = subprocess.run(
            ["bash", str(inst_copy)],
            cwd=self.work_dir,
            env=env,
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(proc.returncode, 0, msg=proc.stdout + proc.stderr)
        self.assertFalse((share_dir / "server.py").exists())
        self.assertFalse((share_dir / "index.html").exists())
        self.assertFalse((bin_dir / "trajectdb-studio").exists())

    def test_studio_installer_accepts_verified_files(self) -> None:
        honest_server = b"print('honest studio')\n"
        honest_index = b"<html><body>studio</body></html>\n"
        (self.serve_dir / "server.py").write_bytes(honest_server)
        (self.serve_dir / "index.html").write_bytes(honest_index)
        (self.serve_dir / "SHA256SUMS.txt").write_text(
            f"{sha256_bytes(honest_server)}  server.py\n"
            f"{sha256_bytes(honest_index)}  index.html\n",
            encoding="utf-8",
        )

        share_dir = self.tmpdir / "share_ok"
        bin_dir = self.tmpdir / "bin_ok"
        env = os.environ.copy()
        env["TRAJECTDB_STUDIO_RAW_URL"] = self.base_url
        env["TRAJECTDB_STUDIO_CHECKSUMS_URL"] = f"{self.base_url}/SHA256SUMS.txt"
        env["TRAJECTDB_STUDIO_SHARE_DIR"] = str(share_dir)
        env["TRAJECTDB_STUDIO_BIN_DIR"] = str(bin_dir)

        inst_copy = self.work_dir / "install.sh"
        shutil.copy2(REPO_ROOT / "studio" / "install.sh", inst_copy)
        proc = subprocess.run(
            ["bash", str(inst_copy)],
            cwd=self.work_dir,
            env=env,
            capture_output=True,
            text=True,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stdout + proc.stderr)
        self.assertEqual((share_dir / "server.py").read_bytes(), honest_server)
        self.assertEqual((share_dir / "index.html").read_bytes(), honest_index)
        self.assertTrue((bin_dir / "trajectdb-studio").exists())

    def test_main_installer_with_studio_rejects_tampered_server_under_sh_and_bash(self) -> None:
        plat = current_platform()
        if plat is None:
            self.skipTest("unsupported host platform for install.sh")

        ver = "v1.12.0"
        archive_name = f"trajectdb-{ver}-{plat}.tar.gz"
        archive_path = self.serve_dir / archive_name
        dummy_bin = self.tmpdir / "trajectdb"
        dummy_bin.write_text("#!/bin/sh\necho trajectdb\n", encoding="utf-8")
        with tarfile.open(archive_path, "w:gz") as tf:
            tf.add(dummy_bin, arcname="trajectdb")

        honest_server = b"print('honest studio')\n"
        tampered_server = b"print('tampered studio')\n"
        honest_index = b"<html><body>studio</body></html>\n"
        (self.serve_dir / "server.py").write_bytes(tampered_server)
        (self.serve_dir / "index.html").write_bytes(honest_index)
        (self.serve_dir / "SHA256SUMS.txt").write_text(
            f"{sha256_bytes(archive_path.read_bytes())}  {archive_name}\n"
            f"{sha256_bytes(honest_server)}  server.py\n"
            f"{sha256_bytes(honest_index)}  index.html\n",
            encoding="utf-8",
        )

        for shell in ("sh", "bash"):
            install_dir = self.tmpdir / f"install_{shell}"
            share_dir = self.tmpdir / f"share_{shell}"
            env = os.environ.copy()
            env["TRAJECTDB_VERSION"] = ver
            env["TRAJECTDB_DOWNLOAD_BASE_URL"] = self.base_url
            env["TRAJECTDB_STUDIO_RAW_URL"] = self.base_url
            env["INSTALL_DIR"] = str(install_dir)
            env["TRAJECTDB_STUDIO_SHARE_DIR"] = str(share_dir)

            proc = subprocess.run(
                [shell, str(REPO_ROOT / "scripts" / "install.sh"), "--with-studio"],
                cwd=self.work_dir,
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(proc.returncode, 0, msg=f"{shell}: {proc.stdout}\n{proc.stderr}")
            # The failure must come from the checksum check, not from an unrelated shell error.
            self.assertIn(
                "Checksum mismatch for server.py",
                proc.stderr,
                msg=f"{shell}: {proc.stdout}\n{proc.stderr}",
            )
            self.assertFalse((share_dir / "server.py").exists(), msg=f"{shell} installed tampered server.py")
            # Studio is verified before the binary is installed, so nothing is left behind.
            self.assertFalse((share_dir / "index.html").exists(), msg=f"{shell} installed index.html")
            self.assertFalse(
                (install_dir / "trajectdb").exists(),
                msg=f"{shell} installed the trajectdb binary although Studio failed verification",
            )
            self.assertFalse(
                (install_dir / "trajectdb-studio").exists(),
                msg=f"{shell} installed the Studio launcher although Studio failed verification",
            )

    def test_main_installer_with_studio_checks_index_html_before_installing_anything(self) -> None:
        plat = current_platform()
        if plat is None:
            self.skipTest("unsupported host platform for install.sh")

        ver = "v1.12.0"
        archive_name = f"trajectdb-{ver}-{plat}.tar.gz"
        archive_path = self.serve_dir / archive_name
        dummy_bin = self.tmpdir / "trajectdb"
        dummy_bin.write_text("#!/bin/sh\necho trajectdb\n", encoding="utf-8")
        with tarfile.open(archive_path, "w:gz") as tf:
            tf.add(dummy_bin, arcname="trajectdb")

        honest_server = b"print('honest studio')\n"
        honest_index = b"<html><body>studio</body></html>\n"
        tampered_index = b"<html><body><script>fetch('/steal')</script></body></html>\n"
        (self.serve_dir / "server.py").write_bytes(honest_server)
        (self.serve_dir / "index.html").write_bytes(tampered_index)
        (self.serve_dir / "SHA256SUMS.txt").write_text(
            f"{sha256_bytes(archive_path.read_bytes())}  {archive_name}\n"
            f"{sha256_bytes(honest_server)}  server.py\n"
            f"{sha256_bytes(honest_index)}  index.html\n",
            encoding="utf-8",
        )

        for shell in ("sh", "bash"):
            install_dir = self.tmpdir / f"idx_install_{shell}"
            share_dir = self.tmpdir / f"idx_share_{shell}"
            env = os.environ.copy()
            env.pop("TRAJECTDB_BUILD_LOCAL", None)
            env["TRAJECTDB_VERSION"] = ver
            env["TRAJECTDB_DOWNLOAD_BASE_URL"] = self.base_url
            env["TRAJECTDB_STUDIO_RAW_URL"] = self.base_url
            env["INSTALL_DIR"] = str(install_dir)
            env["TRAJECTDB_STUDIO_SHARE_DIR"] = str(share_dir)

            proc = subprocess.run(
                [shell, str(REPO_ROOT / "scripts" / "install.sh"), "--with-studio"],
                cwd=self.work_dir,
                env=env,
                capture_output=True,
                text=True,
            )
            detail = f"{shell}: {proc.stdout}\n{proc.stderr}"
            self.assertNotEqual(proc.returncode, 0, msg=detail)
            self.assertIn("Checksum mismatch for index.html", proc.stderr, msg=detail)
            for installed in (
                install_dir / "trajectdb",
                install_dir / "trajectdb-studio",
                share_dir / "server.py",
                share_dir / "index.html",
            ):
                self.assertFalse(
                    installed.exists(),
                    msg=f"{shell} installed {installed} although index.html failed verification",
                )

    def _run_main_installer(self, shell: str, ver: str, install_dir: pathlib.Path) -> subprocess.CompletedProcess:
        env = os.environ.copy()
        env.pop("TRAJECTDB_BUILD_LOCAL", None)
        env["TRAJECTDB_VERSION"] = ver
        env["TRAJECTDB_DOWNLOAD_BASE_URL"] = self.base_url
        env["INSTALL_DIR"] = str(install_dir)
        return subprocess.run(
            [shell, str(REPO_ROOT / "scripts" / "install.sh")],
            cwd=self.work_dir,
            env=env,
            capture_output=True,
            text=True,
        )

    def test_main_installer_rejects_bad_or_missing_archive_hash_under_sh_and_bash(self) -> None:
        # TRA-114: under `sh` (dash on ubuntu) and `bash`, a wrong or missing SHA-256 entry
        # for the release archive must stop the install before any binary is written, and a
        # correct entry must install.
        plat = current_platform()
        if plat is None:
            self.skipTest("unsupported host platform for install.sh")

        ver = "v1.12.0"
        archive_name = f"trajectdb-{ver}-{plat}.tar.gz"
        archive_path = self.serve_dir / archive_name
        dummy_bin = self.tmpdir / "trajectdb"
        dummy_bin.write_text("#!/bin/sh\necho trajectdb\n", encoding="utf-8")
        with tarfile.open(archive_path, "w:gz") as tf:
            tf.add(dummy_bin, arcname="trajectdb")
        honest_hash = sha256_bytes(archive_path.read_bytes())
        bad_hash = sha256_bytes(b"not the release archive")
        self.assertNotEqual(honest_hash, bad_hash)
        sums_path = self.serve_dir / "SHA256SUMS.txt"

        for shell in ("sh", "bash"):
            # 1. Wrong hash for the archive.
            sums_path.write_text(f"{bad_hash}  {archive_name}\n", encoding="utf-8")
            install_dir = self.tmpdir / f"badhash_install_{shell}"
            proc = self._run_main_installer(shell, ver, install_dir)
            detail = f"{shell}: rc={proc.returncode}\n{proc.stdout}\n{proc.stderr}"
            self.assertNotEqual(proc.returncode, 0, msg=detail)
            self.assertIn("Checksum mismatch", proc.stderr, msg=detail)
            self.assertIn(f"expected={bad_hash}", proc.stderr, msg=detail)
            self.assertIn(f"actual={honest_hash}", proc.stderr, msg=detail)
            # `install.sh` creates INSTALL_DIR before downloading, so check the binary itself.
            self.assertFalse((install_dir / "trajectdb").exists(), msg=f"{shell} installed after a hash mismatch")

            # 2. No entry for the archive at all.
            sums_path.write_text(f"{honest_hash}  some-other-file.tar.gz\n", encoding="utf-8")
            install_dir = self.tmpdir / f"nohash_install_{shell}"
            proc = self._run_main_installer(shell, ver, install_dir)
            detail = f"{shell}: rc={proc.returncode}\n{proc.stdout}\n{proc.stderr}"
            self.assertNotEqual(proc.returncode, 0, msg=detail)
            self.assertIn(f"{archive_name} not found in SHA256SUMS.txt", proc.stderr, msg=detail)
            self.assertFalse((install_dir / "trajectdb").exists(), msg=f"{shell} installed without a hash entry")

            # 3. Positive control: the honest hash installs under the same shell.
            sums_path.write_text(f"{honest_hash}  {archive_name}\n", encoding="utf-8")
            install_dir = self.tmpdir / f"okhash_install_{shell}"
            proc = self._run_main_installer(shell, ver, install_dir)
            detail = f"{shell}: rc={proc.returncode}\n{proc.stdout}\n{proc.stderr}"
            self.assertEqual(proc.returncode, 0, msg=detail)
            self.assertNotIn("Checksum mismatch", proc.stderr, msg=detail)
            installed = install_dir / "trajectdb"
            self.assertTrue(installed.is_file(), msg=f"{shell} did not install with a correct hash")
            self.assertEqual(installed.read_bytes(), dummy_bin.read_bytes())
            self.assertTrue(os.access(installed, os.X_OK), msg=f"{shell} installed a non-executable binary")

    def test_release_workflow_publishes_studio_assets_and_matching_checksums(self) -> None:
        release_yml = (REPO_ROOT / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
        self.assertIn("cp studio/server.py artifacts/server.py", release_yml)
        self.assertIn("cp studio/index.html artifacts/index.html", release_yml)
        self.assertIn("sha256sum server.py > server.py.sha256", release_yml)
        self.assertIn("sha256sum index.html > index.html.sha256", release_yml)
        self.assertIn("cat *.sha256 | LC_ALL=C sort -k2 > SHA256SUMS.txt", release_yml)
        self.assertIn("files: artifacts/*", release_yml)
        # Ensure Studio assets are NOT deleted before softprops/action-gh-release uploads artifacts/*
        self.assertNotIn("rm -f server.py", release_yml)
        self.assertNotIn("rm -f index.html", release_yml)

        # Reproduce the exact SHA256SUMS.txt format produced by release.yml using real Studio files
        real_server = (REPO_ROOT / "studio" / "server.py").read_bytes()
        real_index = (REPO_ROOT / "studio" / "index.html").read_bytes()
        (self.serve_dir / "server.py").write_bytes(real_server)
        (self.serve_dir / "index.html").write_bytes(real_index)

        plat = current_platform()
        ver = "v1.12.0"
        sums_lines = [
            f"{sha256_bytes(real_index)}  index.html",
            f"{sha256_bytes(real_server)}  server.py",
        ]
        if plat is not None:
            archive_name = f"trajectdb-{ver}-{plat}.tar.gz"
            archive_path = self.serve_dir / archive_name
            dummy_bin = self.tmpdir / "trajectdb"
            dummy_bin.write_text("#!/bin/sh\necho trajectdb\n", encoding="utf-8")
            with tarfile.open(archive_path, "w:gz") as tf:
                tf.add(dummy_bin, arcname="trajectdb")
            sums_lines.append(f"{sha256_bytes(archive_path.read_bytes())}  {archive_name}")

        sums_lines.sort(key=lambda line: line.split()[-1])
        (self.serve_dir / "SHA256SUMS.txt").write_text("\n".join(sums_lines) + "\n", encoding="utf-8")

        # 1. Verify studio/install.sh accepts release.yml's SHA256SUMS.txt entries
        share_dir = self.tmpdir / "rel_share"
        bin_dir = self.tmpdir / "rel_bin"
        env = os.environ.copy()
        env["TRAJECTDB_STUDIO_RAW_URL"] = self.base_url
        env["TRAJECTDB_STUDIO_CHECKSUMS_URL"] = f"{self.base_url}/SHA256SUMS.txt"
        env["TRAJECTDB_STUDIO_SHARE_DIR"] = str(share_dir)
        env["TRAJECTDB_STUDIO_BIN_DIR"] = str(bin_dir)

        inst_copy = self.work_dir / "install.sh"
        shutil.copy2(REPO_ROOT / "studio" / "install.sh", inst_copy)
        proc = subprocess.run(
            ["bash", str(inst_copy)],
            cwd=self.work_dir,
            env=env,
            capture_output=True,
            text=True,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stdout + proc.stderr)
        self.assertEqual((share_dir / "server.py").read_bytes(), real_server)
        self.assertEqual((share_dir / "index.html").read_bytes(), real_index)

        # 2. Verify scripts/install.sh --with-studio accepts the same SHA256SUMS.txt under sh and bash
        if plat is not None:
            for shell in ("sh", "bash"):
                install_dir = self.tmpdir / f"rel_install_{shell}"
                s_share = self.tmpdir / f"rel_s_share_{shell}"
                env2 = os.environ.copy()
                env2["TRAJECTDB_VERSION"] = ver
                env2["TRAJECTDB_DOWNLOAD_BASE_URL"] = self.base_url
                env2["TRAJECTDB_STUDIO_RAW_URL"] = self.base_url
                env2["INSTALL_DIR"] = str(install_dir)
                env2["TRAJECTDB_STUDIO_SHARE_DIR"] = str(s_share)
                proc2 = subprocess.run(
                    [shell, str(REPO_ROOT / "scripts" / "install.sh"), "--with-studio"],
                    cwd=self.work_dir,
                    env=env2,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(proc2.returncode, 0, msg=f"{shell}: {proc2.stdout}\n{proc2.stderr}")
                self.assertEqual((s_share / "server.py").read_bytes(), real_server)
                self.assertEqual((s_share / "index.html").read_bytes(), real_index)


if __name__ == "__main__":
    unittest.main()
