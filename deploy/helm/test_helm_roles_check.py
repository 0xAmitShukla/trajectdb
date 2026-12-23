#!/usr/bin/env python3
"""The optional shard init container runs `trajectdb roles check` on the data volume with the API
key Secret before the server starts, with the shard's object store, prefix and node ID so an
object-store primary shard (the chart default) is checked too. It is off by default and refuses to
render for stateless shards, whose roles are not on /data, or without auth."""

import re
import shutil
import subprocess
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
CHART_DIR = REPO_ROOT / "deploy" / "helm" / "trajectdb"
VALUES_FILE = CHART_DIR / "values.yaml"
ENABLE = ("--set", "shards.rolesCheck.enabled=true")
LOCAL_SHARDS = ("--set", "objectStore.primary=false")


class TestRolesCheckValues(unittest.TestCase):
    """Checks that run without the helm CLI."""

    def test_roles_check_is_off_by_default(self):
        values_text = VALUES_FILE.read_text(encoding="utf-8")
        block = re.search(r"(?m)^shards:\n((?:[ \t]+.*\n|[ \t]*\n)*)", values_text)
        self.assertIsNotNone(block, "no top-level shards: block in values.yaml")
        self.assertRegex(block.group(1), r"(?m)^  rolesCheck:\n    enabled: false$")


@unittest.skipUnless(shutil.which("helm"), "helm CLI not installed")
class TestRolesCheckRender(unittest.TestCase):
    """`helm template` renders the roles-check init container only when it is enabled and usable."""

    def _render(self, *extra_args: str) -> subprocess.CompletedProcess:
        cmd = ["helm", "template", "trajectdb", str(CHART_DIR), *extra_args]
        return subprocess.run(cmd, capture_output=True, text=True, cwd=str(REPO_ROOT))

    def _shard(self, rendered: str) -> str:
        docs = [
            d for d in re.split(r"(?m)^---$", rendered)
            if re.search(r"(?m)^kind: StatefulSet$", d) and re.search(r"(?m)^  name: trajectdb-shard$", d)
        ]
        self.assertEqual(len(docs), 1, "expected exactly one shard StatefulSet")
        return docs[0]

    def _init_containers(self, *extra_args: str) -> str:
        res = self._render(*extra_args)
        self.assertEqual(res.returncode, 0, res.stderr)
        shard = self._shard(res.stdout)
        self.assertIn("initContainers:", shard)
        return shard.split("initContainers:", 1)[1].split("\n      containers:", 1)[0]

    def test_default_render_has_no_roles_check(self):
        res = self._render()
        self.assertEqual(res.returncode, 0, res.stderr)
        shard = self._shard(res.stdout)
        self.assertNotIn("roles-check", shard)
        self.assertNotIn("initContainers:", shard)

    def test_enabled_render_checks_the_data_volume_with_the_key_secret(self):
        init = self._init_containers(*ENABLE, *LOCAL_SHARDS)
        self.assertIn("- name: roles-check", init)
        self.assertRegex(
            init,
            r"(?m)^ +- roles\n +- check\n +- --data\n +- /data\n"
            r" +- --api-keys-file\n +- /etc/trajectdb/auth/api-keys$",
        )
        self.assertRegex(init, r"(?m)^ +- --kms-key-file\n +- /etc/trajectdb/kms/kms-keys$")
        for mount in (
            "mountPath: /data",
            "mountPath: /etc/trajectdb/auth",
            "mountPath: /etc/trajectdb/kms",
            "mountPath: /tmp",
        ):
            self.assertIn(mount, init)
        self.assertIn("readOnlyRootFilesystem: true", init)
        self.assertIn("allowPrivilegeEscalation: false", init)
        self.assertNotIn("--object-store-primary", init)

    def test_enabled_render_without_kms_passes_no_key_ring(self):
        init = self._init_containers(*ENABLE, *LOCAL_SHARDS, "--set", "kms.enabled=false")
        self.assertIn("- name: roles-check", init)
        self.assertNotIn("--kms-key-file", init)
        self.assertNotIn("/etc/trajectdb/kms", init)

    def test_enabled_render_on_object_store_primary_shards_uses_the_server_object_store(self):
        # The chart default is objectStore.primary=true. The check gets the server's object
        # store settings, credentials, prefix and node ID, so it mounts the shard's eval SSTs.
        init = self._init_containers(*ENABLE)
        self.assertIn("- name: roles-check", init)
        self.assertRegex(init, r"(?m)^ +- --node-id\n +- \$\(POD_NAME\)$")
        self.assertRegex(init, r"(?m)^ +- --object-store-prefix\n +- cluster-v3/\$\(POD_NAME\)$")
        self.assertRegex(init, r"(?m)^ +- --object-store-primary$")
        self.assertRegex(init, r"(?m)^ +- configMapRef:\n +name: trajectdb-config$")
        self.assertRegex(init, r"(?m)^ +- secretRef:\n +name: trajectdb-s3-creds$")
        self.assertRegex(
            init,
            r"(?m)^ +- name: POD_NAME\n +valueFrom:\n +fieldRef:\n +fieldPath: metadata\.name$",
        )
        self.assertNotIn("object-store-ca", init)

    def test_enabled_render_mounts_the_object_store_ca_and_skips_the_secret_under_irsa(self):
        init = self._init_containers(
            *ENABLE,
            "--set", "objectStore.caSecret=object-store-ca-secret",
            "--set", "objectStore.useIrsa=true",
        )
        self.assertRegex(
            init,
            r"(?m)^ +- name: object-store-ca\n +mountPath: /etc/trajectdb/object-store-ca\n"
            r" +readOnly: true$",
        )
        self.assertIn("configMapRef:", init)
        self.assertNotIn("secretRef:", init)

    def test_roles_check_refuses_shards_whose_roles_are_not_on_the_data_volume(self):
        cases = {
            "stateless": (*ENABLE, *LOCAL_SHARDS, "--set", "statelessS3.enabled=true"),
            "stateless on object-store primary": (*ENABLE, "--set", "statelessS3.enabled=true"),
            "no auth": (*ENABLE, *LOCAL_SHARDS, "--set", "auth.enabled=false"),
        }
        for name, args in cases.items():
            with self.subTest(case=name):
                res = self._render(*args)
                self.assertNotEqual(res.returncode, 0, res.stdout)
                self.assertIn("shards.rolesCheck.enabled requires", res.stderr)


if __name__ == "__main__":
    unittest.main()
