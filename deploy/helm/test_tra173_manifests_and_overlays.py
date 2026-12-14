#!/usr/bin/env python3
"""TRA-173 checks for the raw Kubernetes manifests, chart text and the local-dev overlay.

CI runs every deploy/helm/test_*.py in the container-and-k8s job, where the helm CLI is installed.
"""

import re
import shutil
import subprocess
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
CHART_DIR = REPO_ROOT / "deploy" / "helm" / "trajectdb"
VALUES_FILE = CHART_DIR / "values.yaml"
LOCAL_DEV = CHART_DIR / "values" / "values-local-dev.yaml"
RAW_DIR = REPO_ROOT / "deploy" / "kubernetes"
GRAFANA_PGWIRE = REPO_ROOT / "deploy" / "grafana" / "provisioning" / "datasources" / "trajectdb-pgwire.yaml"
# The tag, plus an optional pinned digest after it.
IMAGE_REF = re.compile(r"ghcr\.io/future-agi/trajectdb:([A-Za-z0-9_.-]+)(?:@sha256:[0-9a-f]{64})?")


def cargo_version():
    package = (REPO_ROOT / "Cargo.toml").read_text(encoding="utf-8").split("[package]", 1)[1]
    return re.search(r'(?m)^version\s*=\s*"([^"]+)"', package).group(1)


class TestRawManifestsAndChartText(unittest.TestCase):
    """Static checks; they need no helm CLI."""

    def test_raw_manifest_images_use_the_release_tag(self):
        expected = f"v{cargo_version()}"
        seen = 0
        for path in sorted(RAW_DIR.glob("*.yaml")):
            for match in IMAGE_REF.finditer(path.read_text(encoding="utf-8")):
                seen += 1
                self.assertEqual(
                    match.group(1), expected,
                    f"{path.relative_to(REPO_ROOT)}: image tag {match.group(1)}, expected {expected} "
                    "(the version in Cargo.toml)",
                )
        self.assertGreater(seen, 0, "no ghcr.io/future-agi/trajectdb image reference under deploy/kubernetes")

    def test_raw_manifest_readme_describes_only_what_exists(self):
        readme = (RAW_DIR / "README.md").read_text(encoding="utf-8")
        # No digest variable, renderer or 0.3.0 pin exists in the repository.
        for stale in ("TRAJECTDB_IMAGE_DIGEST", "renderer", "0.3.0"):
            self.assertNotIn(stale, readme, f"deploy/kubernetes/README.md still mentions {stale}")
        self.assertIn(Path(__file__).name, readme, "the README must name the tag check")

    def test_pgwire_clients_target_the_coordinator_service(self):
        notes = (CHART_DIR / "templates" / "NOTES.txt").read_text(encoding="utf-8")
        self.assertNotRegex(
            notes, r"-shards\.\{\{ \.Release\.Namespace \}\}\.svc\.cluster\.local:5432",
            "NOTES.txt points PGwire clients at the headless shard Service",
        )
        self.assertIn(
            '{{ include "trajectdb.fullname" . }}.{{ .Release.Namespace }}.svc.cluster.local:'
            "{{ .Values.pgwire.port | default 5432 }}",
            notes,
        )
        self.assertIn("pgwire.enabled", notes)
        datasource = GRAFANA_PGWIRE.read_text(encoding="utf-8")
        url = re.search(r"(?m)^\s*url: \$\{TRAJECTDB_PGWIRE_ADDR:-([^}]+)\}", datasource)
        self.assertIsNotNone(url, "Grafana PGwire datasource has no TRAJECTDB_PGWIRE_ADDR default")
        # The coordinator Service of a release named trajectdb in namespace trajectdb.
        self.assertEqual(url.group(1), "trajectdb.trajectdb.svc.cluster.local:5432")

    def test_backup_verify_is_described_as_a_drill_that_keeps_nothing(self):
        values = VALUES_FILE.read_text(encoding="utf-8")
        comment = values.split("\nbackupVerify:", 1)[0].rsplit("\n\n", 1)[1]
        self.assertNotIn("Scheduled backup", comment)
        self.assertIn("Verify-only", comment)
        self.assertIn("DELETES", comment)
        cronjob = (CHART_DIR / "templates" / "backup-verify-cronjob.yaml").read_text(encoding="utf-8")
        # The job still deletes each verified backup, so its log must not call it a PITR backup.
        self.assertIn('rm -rf "${BACKUP_DIR}"', cronjob)
        self.assertNotIn("PITR backup", cronjob)
        self.assertIn("no backup is kept", cronjob)


@unittest.skipUnless(shutil.which("helm"), "helm CLI not installed")
class TestLocalDevOverlayInsecureBind(unittest.TestCase):
    """values-local-dev.yaml must make the chart pass --allow-insecure-bind, and only there."""

    def _render(self, *extra_args):
        cmd = ["helm", "template", "trajectdb", str(CHART_DIR), *extra_args]
        res = subprocess.run(cmd, capture_output=True, text=True, cwd=str(REPO_ROOT))
        self.assertEqual(res.returncode, 0, res.stderr)
        return res.stdout

    def _workload(self, rendered, kind, name):
        docs = [
            d for d in re.split(r"(?m)^---$", rendered)
            if re.search(rf"(?m)^kind: {kind}$", d) and re.search(rf"(?m)^  name: {re.escape(name)}$", d)
        ]
        self.assertEqual(len(docs), 1, f"expected exactly one {kind} named {name}")
        return docs[0]

    def test_local_dev_overlay_passes_allow_insecure_bind(self):
        out = self._render("-f", str(LOCAL_DEV))
        shard = self._workload(out, "StatefulSet", "trajectdb-shard")
        coordinator = self._workload(out, "Deployment", "trajectdb-coordinator")
        for name, doc in (("shard StatefulSet", shard), ("coordinator Deployment", coordinator)):
            self.assertRegex(doc, r"(?m)^\s+- --allow-insecure-bind$", f"local-dev {name} lacks --allow-insecure-bind")
            self.assertNotIn("--tls-cert", doc, f"local-dev {name} unexpectedly enables TLS")

    def test_default_install_never_passes_allow_insecure_bind(self):
        self.assertNotIn("--allow-insecure-bind", self._render())

    def test_tls_install_ignores_allow_insecure_bind(self):
        self.assertNotIn("--allow-insecure-bind", self._render("--set", "allowInsecureBind=true"))


if __name__ == "__main__":
    unittest.main()
