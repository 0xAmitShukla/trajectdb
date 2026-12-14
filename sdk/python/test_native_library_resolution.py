"""Resolve names only. None of the empty fixture files is loaded."""
import importlib.util
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch


class NativeLibraryResolution(unittest.TestCase):
    def load_copy(self, module_file):
        module_file.parent.mkdir(parents=True)
        shutil.copyfile(Path(__file__).with_name("trajectdb.py"), module_file)
        spec = importlib.util.spec_from_file_location("trajectdb_copy", module_file)
        sdk = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, {spec.name: sdk}):
            spec.loader.exec_module(sdk)
        return sdk

    def test_installed_module_ignores_work_directory(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ):
            os.environ.pop("TRAJECTDB_LIB_PATH", None)
            root = Path(tmp).resolve()
            sdk = self.load_copy(root / "install" / "site-packages" / "trajectdb.py")
            work = root / "work"
            original = os.getcwd()
            work.mkdir()
            try:
                os.chdir(work)
                for system, filename in [
                    ("Linux", "libtrajectdb.so"),
                    ("Darwin", "libtrajectdb.dylib"),
                    ("Windows", "trajectdb.dll"),
                ]:
                    with self.subTest(system=system), patch.object(sdk.platform, "system", return_value=system):
                        for directory in [work, work / "target/release", work / "target/debug"]:
                            directory.mkdir(parents=True, exist_ok=True)
                            (directory / filename).touch()
                        try:
                            resolved = Path(sdk._find_native_library())
                        except sdk.TrajectEmbeddedError as exc:
                            self.assertIn("TRAJECTDB_LIB_PATH", str(exc))
                        else:
                            self.assertTrue(resolved.is_absolute())
                            self.assertNotIn(work, resolved.parents)
            finally:
                os.chdir(original)

    def test_explicit_paths_override_module_local_install(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ):
            os.environ.pop("TRAJECTDB_LIB_PATH", None)
            root = Path(tmp).resolve()
            sdk = self.load_copy(root / "install" / "site-packages" / "trajectdb.py")
            with patch.object(sdk.platform, "system", return_value="Linux"):
                packaged = Path(sdk.__file__).with_name("libtrajectdb.so")
                packaged.touch()
                self.assertEqual(sdk._find_native_library(), str(packaged))
                override = root / "configured.so"
                override.touch()
                os.environ["TRAJECTDB_LIB_PATH"] = str(override)
                self.assertEqual(sdk._find_native_library(), str(override))
                self.assertEqual(sdk._find_native_library("chosen.so"), "chosen.so")


if __name__ == "__main__":
    unittest.main()
