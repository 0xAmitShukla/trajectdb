"""Build both SDK wheel variants offline, including a rebuild without the native library."""

from email.parser import Parser
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
import unittest
import zipfile

from packaging.tags import sys_tags
from packaging.utils import parse_wheel_filename


SDK = Path(__file__).resolve().parents[1] / "sdk/python"


class WheelTags(unittest.TestCase):
    def test_platform_tracks_bundle_across_rebuilds(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "sdk"
            source.mkdir()
            for name in ("setup.py", "pyproject.toml", "trajectdb.py", "trajectdb_dlpack.py", "README.md"):
                if (SDK / name).is_file():
                    shutil.copyfile(SDK / name, source / name)

            filename = {"Windows": "trajectdb.dll", "Darwin": "libtrajectdb.dylib"}.get(
                platform.system(), "libtrajectdb.so"
            )
            fixture = root / filename
            fixture.write_bytes(b"Wheel layout fixture only. Never loaded.")
            for mode in ("pure", "native", "pure-again", "legacy-rebuild"):
                native = mode == "native"
                env = os.environ.copy()
                env.pop("TRAJECTDB_LIB_PATH", None)
                if native:
                    env["TRAJECTDB_LIB_PATH"] = str(fixture)
                if mode == "legacy-rebuild":
                    # Earlier releases staged native libraries in the pure build directory.
                    stale = source / "build/lib/_trajectdb_native"
                    stale.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(fixture, stale / filename)
                dist = root / mode
                result = subprocess.run(
                    [sys.executable, "-m", "build", "--wheel", "--no-isolation", "--outdir", str(dist)],
                    cwd=source, env=env, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                wheel, = dist.glob("*.whl")
                tag, = parse_wheel_filename(wheel.name)[3]
                with zipfile.ZipFile(wheel) as archive:
                    metadata, = (p for p in archive.namelist() if p.endswith(".dist-info/WHEEL"))
                    info = Parser().parsestr(archive.read(metadata).decode())
                    print(mode, wheel.name, info["Root-Is-Purelib"], flush=True)
                    self.assertEqual(info["Tag"], str(tag))
                    self.assertEqual(info["Root-Is-Purelib"], str(not native).lower())
                    self.assertEqual((tag.interpreter, tag.abi), ("py3", "none"))
                    self.assertEqual(tag.platform == "any", not native)
                    self.assertIn(tag, set(sys_tags()))
                    self.assertEqual(f"_trajectdb_native/{filename}" in archive.namelist(), native)
                    self.assertIn("trajectdb.py", archive.namelist())
                    self.assertIn("trajectdb_dlpack.py", archive.namelist())
                    if mode == "pure":
                        # Verify the installed wheel imports all dataset classes from outside
                        # the repo tree without torch installed.
                        site = root / "site"
                        site.mkdir(exist_ok=True)
                        archive.extractall(site)
                        imp_env = os.environ.copy()
                        imp_env["PYTHONPATH"] = str(site)
                        imp_res = subprocess.run(
                            [
                                sys.executable,
                                "-I",
                                "-c",
                                (
                                    "import sys; sys.path.insert(0, sys.argv[1]); "
                                    "sys.modules['torch'] = None; "
                                    "import trajectdb; "
                                    "from trajectdb_dlpack import "
                                    "TrajectDbRlvrIterableDataset, TrajectDbGrainSource, TrajectDbRayDatasource; "
                                    "assert TrajectDbRlvrIterableDataset and TrajectDbGrainSource and TrajectDbRayDatasource"
                                ),
                                str(site),
                            ],
                            cwd=tempfile.gettempdir(),
                            env=imp_env,
                            capture_output=True,
                            text=True,
                        )
                        self.assertEqual(imp_res.returncode, 0, imp_res.stdout + imp_res.stderr)


if __name__ == "__main__":
    unittest.main()
