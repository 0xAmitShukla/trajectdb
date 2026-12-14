"""Setuptools build hook for TrajectDB Python SDK.

When installed from a TrajectDB source checkout (`pip install ./sdk/python`), this hook:
1. Bundles a prebuilt `libtrajectdb.{dylib,so,dll}` (if present in `TRAJECTDB_LIB_PATH`,
   `target/release`, `target/edge`, or `target/debug`) into `_trajectdb_native/` inside the wheel.
2. Emits `_trajectdb_build_meta.py` recording the checkout root so `trajectdb.open()` still
   discovers `libtrajectdb` automatically even if `cargo build --release --lib` is run after
   `pip install ./sdk/python` or from a different working directory.
"""

from __future__ import annotations

import os
import platform
import shutil
from pathlib import Path

from setuptools import Distribution, setup
from setuptools.command.bdist_wheel import bdist_wheel as _bdist_wheel
from setuptools.command.build_py import build_py as _build_py


def _native_lib_names() -> list[str]:
    sys_name = platform.system().lower()
    if sys_name == "darwin":
        return ["libtrajectdb.dylib"]
    if sys_name == "windows":
        return ["trajectdb.dll", "libtrajectdb.dll"]
    return ["libtrajectdb.so"]


def _detect_repo_root() -> Path | None:
    sdk_dir = Path(__file__).resolve().parent
    candidate = sdk_dir.parent.parent
    if (candidate / "Cargo.toml").is_file():
        return candidate
    return None


def _locate_prebuilt_native_lib(repo_root: Path | None) -> Path | None:
    names = _native_lib_names()
    env_lib = os.environ.get("TRAJECTDB_LIB_PATH")
    if env_lib:
        p = Path(env_lib)
        if p.is_file():
            return p
        if p.is_dir():
            for nm in names:
                cand = p / nm
                if cand.is_file():
                    return cand

    sdk_dir = Path(__file__).resolve().parent
    search_dirs: list[Path] = [sdk_dir]
    if repo_root is not None:
        search_dirs.extend(
            [
                repo_root / "target" / "release",
                repo_root / "target" / "edge",
                repo_root / "target" / "debug",
            ]
        )
    for d in search_dirs:
        for nm in names:
            cand = d / nm
            if cand.is_file():
                return cand
    return None


# Resolve once so the build directory, copied files and wheel metadata agree.
REPO_ROOT = _detect_repo_root()
PREBUILT = _locate_prebuilt_native_lib(REPO_ROOT)


class SDKDistribution(Distribution):
    def has_ext_modules(self) -> bool:
        # Use platlib and a distinct platform build directory for binary wheels.
        return PREBUILT is not None or super().has_ext_modules()


class SDKWheel(_bdist_wheel):
    def get_tag(self) -> tuple[str, str, str]:
        tag = super().get_tag()
        if PREBUILT is None:
            return tag
        # ctypes loads a standalone C ABI library, independent of CPython's ABI.
        return "py3", "none", tag[2]


class BuildPyWithNativeMeta(_build_py):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._extra_outputs: list[str] = []

    def run(self) -> None:
        super().run()
        if getattr(self, "editable_mode", False):
            return

        build_lib = Path(self.build_lib)
        build_lib.mkdir(parents=True, exist_ok=True)
        native_dir = build_lib / "_trajectdb_native"
        # A previous build may have staged a binary in build/lib before the
        # separate platform build directory was introduced. Never ship it in a pure wheel.
        if PREBUILT is None and native_dir.is_dir():
            for old in native_dir.iterdir():
                if old.is_file() and old.suffix.lower() in {".so", ".dylib", ".dll"}:
                    old.unlink()

        bundled_name: str | None = None
        if PREBUILT is not None:
            native_dir.mkdir(parents=True, exist_ok=True)
            dst = native_dir / PREBUILT.name
            shutil.copy2(PREBUILT, dst)
            bundled_name = PREBUILT.name
            self._extra_outputs.append(str(dst))

        meta_path = build_lib / "_trajectdb_build_meta.py"
        meta_lines = [
            '"""Auto-generated TrajectDB native library discovery metadata."""',
            f"SOURCE_REPO_ROOT = {str(REPO_ROOT)!r}" if REPO_ROOT is not None else "SOURCE_REPO_ROOT = None",
            f"BUNDLED_LIB_NAME = {bundled_name!r}",
            "",
        ]
        meta_path.write_text("\n".join(meta_lines), encoding="utf-8")
        self._extra_outputs.append(str(meta_path))

    def get_outputs(self, include_bytecode: bool = True) -> list[str]:
        outputs = list(super().get_outputs(include_bytecode=include_bytecode))
        for p in self._extra_outputs:
            if p not in outputs:
                outputs.append(p)
        return outputs


setup(
    distclass=SDKDistribution,
    cmdclass={"build_py": BuildPyWithNativeMeta, "bdist_wheel": SDKWheel},
)
