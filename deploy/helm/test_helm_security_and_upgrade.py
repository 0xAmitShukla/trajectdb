#!/usr/bin/env python3
"""Unit tests for TrajectDB Helm chart Mesh-TLS security defaults, Multi-Raft guards, and upgrade safety."""

import glob
import os
import re
import shutil
import subprocess
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
CHART_DIR = REPO_ROOT / "deploy" / "helm" / "trajectdb"
VALUES_FILE = CHART_DIR / "values.yaml"
K8S_DOC = REPO_ROOT / "docs" / "operations" / "kubernetes.md"


class TestHelmValuesStatic(unittest.TestCase):
    """Static checks that run even when helm CLI is unavailable."""

    def test_secure_mesh_tls_defaults_match_k8s_docs(self):
        values_text = VALUES_FILE.read_text(encoding="utf-8")
        doc_text = K8S_DOC.read_text(encoding="utf-8")

        block = re.search(r"^meshTls:\n((?:[ \t]+.*\n|[ \t]*\n)*)", values_text, re.M)
        self.assertIsNotNone(block)
        self.assertRegex(block.group(1), r"(?m)^  perPodCerts: true\b")
        self.assertIn('existingSecret: "trajectdb-mesh-tls"', values_text)
        self.assertIn('coordinatorSecret: "trajectdb-coordinator-mesh-tls"', values_text)
        self.assertIn('readersSecret: "trajectdb-readers-mesh-tls"', values_text)
        self.assertIn('backupVerifySecret: "trajectdb-backup-mesh-tls"', values_text)
        self.assertIn('podManagementPolicy: "Parallel"', values_text)

        for secret_name in (
            "trajectdb-mesh-tls",
            "trajectdb-coordinator-mesh-tls",
            "trajectdb-readers-mesh-tls",
            "trajectdb-backup-mesh-tls",
        ):
            self.assertIn(secret_name, doc_text)

    def test_pod_management_policy_upgrade_guidance_pins_live_value(self):
        """TRA-409: podManagementPolicy is immutable, and charts 4da7aed..942be89 rendered OrderedReady
        for multiRaft. The chart now defaults to Parallel, so every upgrade path must tell operators to
        read the live value and pin it, and nothing may claim upgrades never hit the rejection."""
        live_read = "{.spec.podManagementPolicy}"
        pin_flag = "shards.podManagementPolicy"

        notes = (CHART_DIR / "templates" / "NOTES.txt").read_text(encoding="utf-8")
        notes_lines = [line for line in notes.splitlines() if "podManagementPolicy" in line]
        self.assertTrue(notes_lines, "NOTES.txt must explain podManagementPolicy on upgrade")
        for line in notes_lines:
            self.assertNotRegex(line.lower(), r"\bnever\b", f"NOTES.txt overclaims upgrade safety: {line}")
        self.assertTrue(any(live_read in line for line in notes_lines), "NOTES.txt must show how to read the live value")

        values_text = VALUES_FILE.read_text(encoding="utf-8")
        shards_block = re.search(r"^shards:\n((?:[ \t]+.*\n|[ \t]*\n)*)", values_text, re.M)
        self.assertIsNotNone(shards_block)
        self.assertIn(live_read, shards_block.group(1))
        self.assertIn("OrderedReady", shards_block.group(1))
        self.assertNotRegex(shards_block.group(1).lower(), r"\bnever\b")

        prod_doc = (REPO_ROOT / "docs" / "operations" / "production-deployment.md").read_text(encoding="utf-8")
        self.assertIn(live_read, prod_doc)
        self.assertIn(f"--set {pin_flag}=", prod_doc)

        # The sandbox overlay is Multi-Raft and is applied with `helm upgrade --install`.
        sandbox = (REPO_ROOT / "deploy" / "k8s-sandbox" / "trajectdb-values-sandbox.yaml").read_text(encoding="utf-8")
        self.assertRegex(sandbox, r"(?m)^multiRaft:\n  enabled: true$")
        self.assertIn("helm upgrade --install", sandbox)
        self.assertIn(live_read, sandbox)
        self.assertIn(f"--set {pin_flag}=", sandbox)


@unittest.skipUnless(shutil.which("helm"), "helm CLI not installed")
class TestHelmRenderSecurityAndUpgrade(unittest.TestCase):
    """Live helm lint & template assertions for Mesh-TLS isolation and StatefulSet upgrade safety."""

    def _helm_template(self, *extra_args: str) -> subprocess.CompletedProcess:
        cmd = ["helm", "template", "trajectdb", str(CHART_DIR), *extra_args]
        return subprocess.run(cmd, capture_output=True, text=True, cwd=str(REPO_ROOT))

    def _shard_statefulset(self, rendered: str) -> str:
        docs = [
            d for d in re.split(r"(?m)^---$", rendered)
            if re.search(r"(?m)^kind: StatefulSet$", d) and re.search(r"(?m)^  name: trajectdb-shard$", d)
        ]
        self.assertEqual(len(docs), 1, "expected exactly one shard StatefulSet")
        return docs[0]

    def test_lint_and_template_all_overlays(self):
        overlays = (
            [None]
            + sorted(glob.glob(str(CHART_DIR / "values" / "*.yaml")))
            + [str(REPO_ROOT / "deploy" / "k8s-sandbox" / "trajectdb-values-sandbox.yaml")]
        )
        for overlay in overlays:
            with self.subTest(overlay=overlay or "<default>"):
                lint_cmd = ["helm", "lint", str(CHART_DIR), "--strict"]
                extra = []
                if overlay:
                    lint_cmd.extend(["-f", overlay])
                    extra = ["-f", overlay]
                lint = subprocess.run(lint_cmd, capture_output=True, text=True, cwd=str(REPO_ROOT))
                self.assertEqual(lint.returncode, 0, lint.stdout + lint.stderr)
                rendered = self._helm_template(*extra)
                self.assertEqual(rendered.returncode, 0, rendered.stderr)

    def test_default_install_uses_per_pod_secret_and_dedicated_role_secrets(self):
        res = self._helm_template(
            "--set", "readers.enabled=true",
            "--set", "backupVerify.enabled=true",
            "--set", "backupVerify.sharedBackupClaimName=backup-pvc",
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        out = res.stdout
        self.assertIn("secretName: trajectdb-mesh-tls", out)
        self.assertIn("/etc/trajectdb/mesh-tls/$(POD_NAME).crt", out)
        self.assertIn("/etc/trajectdb/mesh-tls/$(POD_NAME).key", out)
        self.assertIn("secretName: trajectdb-coordinator-mesh-tls", out)
        self.assertIn("secretName: trajectdb-readers-mesh-tls", out)
        self.assertIn("secretName: trajectdb-backup-mesh-tls", out)
        self.assertNotIn("csi.cert-manager.io", out)

    def test_multiraft_keeps_parallel_pod_management_policy_by_default(self):
        res = self._helm_template("--set", "multiRaft.enabled=true")
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertRegex(self._shard_statefulset(res.stdout), r"(?m)^  podManagementPolicy: Parallel$")
        self.assertNotIn("podManagementPolicy: OrderedReady", res.stdout)

    def test_fresh_install_can_opt_into_ordered_ready(self):
        res = self._helm_template(
            "--set", "multiRaft.enabled=true",
            "--set", "shards.podManagementPolicy=OrderedReady",
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("podManagementPolicy: OrderedReady", res.stdout)

    def test_invalid_pod_management_policy_fails(self):
        res = self._helm_template("--set", "shards.podManagementPolicy=Invalid")
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("shards.podManagementPolicy", res.stderr)

    def test_multiraft_tls_fail_guards_reject_shared_or_empty_secrets(self):
        cases = [
            (["--set", "multiRaft.enabled=true", "--set", "meshTls.perPodCerts=false"], "perPodCerts=true"),
            (["--set", "multiRaft.enabled=true", "--set", "meshTls.coordinatorSecret="], "coordinatorSecret"),
            (["--set", "multiRaft.enabled=true", "--set", "meshTls.coordinatorSecret=trajectdb-mesh-tls"], "coordinatorSecret"),
            (["--set", "multiRaft.enabled=true", "--set", "meshTls.readersSecret="], "readersSecret"),
            (["--set", "multiRaft.enabled=true", "--set", "meshTls.readersSecret=trajectdb-mesh-tls"], "readersSecret"),
            (["--set", "multiRaft.enabled=true", "--set", "meshTls.backupVerifySecret="], "backupVerifySecret"),
            (["--set", "multiRaft.enabled=true", "--set", "meshTls.backupVerifySecret=trajectdb-mesh-tls"], "backupVerifySecret"),
        ]
        for args, expected in cases:
            with self.subTest(args=args):
                res = self._helm_template(*args)
                self.assertNotEqual(res.returncode, 0, f"Expected failure for {args}")
                self.assertIn(expected, res.stderr)

    def test_csi_opt_in_renders_cert_manager_csi_volume(self):
        res = self._helm_template(
            "--set", "multiRaft.enabled=true",
            "--set", "meshTls.csi.enabled=true",
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("csi.cert-manager.io", res.stdout)
        docs = res.stdout.split("\n---\n")
        shard = [d for d in docs if "kind: StatefulSet" in d and re.search(r"(?m)^  name: \S+-shard$", d)]
        self.assertEqual(len(shard), 1)
        s = shard[0]
        self.assertIn("csi.cert-manager.io", s)
        self.assertRegex(s, r"- --tls-cert\n\s+- /etc/trajectdb/mesh-tls/tls\.crt\n")
        self.assertRegex(s, r"- --tls-key\n\s+- /etc/trajectdb/mesh-tls/tls\.key\n")
        self.assertRegex(s, r'- name: TRAJECTDB_MULTI_RAFT_CLIENT_CERT\n\s+value: "/etc/trajectdb/mesh-tls/tls\.crt"')
        self.assertNotIn("$(POD_NAME).crt", s)
        self.assertNotIn("$(POD_NAME).key", s)
        # Every shard cert path switch (shards.yaml $shardCert/$shardKey/$preStopCert/$preStopKey)
        # must follow the CSI volume, which holds only tls.crt/tls.key. The coordinator renders
        # tls.crt in every TLS mode, so these checks are scoped to the shard StatefulSet.
        self.assertIn('driver: "csi.cert-manager.io"', s)
        self.assertRegex(s, r'- name: TRAJECTDB_MULTI_RAFT_CLIENT_KEY\n\s+value: "/etc/trajectdb/mesh-tls/tls\.key"')
        self.assertIn("--client-cert /etc/trajectdb/mesh-tls/tls.crt", s)
        self.assertIn("--client-key /etc/trajectdb/mesh-tls/tls.key", s)
        for per_pod_path in ("${POD_NAME}.crt", "${POD_NAME}.key"):
            self.assertNotIn(per_pod_path, s)


if __name__ == "__main__":
    unittest.main()
