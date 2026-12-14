#!/usr/bin/env python3
"""Ensure at most one GitHub Actions workflow can push each GHCR image reference."""

from __future__ import annotations

import pathlib
import re
import sys
import yaml

GHCR_REF_RE = re.compile(
    r"ghcr\.io/([A-Za-z0-9_.\-/${} ]+?):([A-Za-z0-9_.\-/${} ]+)"
)

REPO_VAR_RE = re.compile(
    r"^(?:\$\{\{\s*(?:steps\.[^}]+\.repo_lower|needs\.[^}]+\.repo_lower|github\.repository)\s*\}\}|\$\{?REPO_LOWER\}?)$"
)
VERSION_TAG_VAR_RE = re.compile(
    r"^(?:\$\{\{\s*(?:github\.ref_name|needs\.[^}]+\.tag|steps\.[^}]+\.tag|inputs\.version)\s*\}\}|\$\{?TAG\}?)$"
)


def normalize_ghcr_ref(raw_repo: str, raw_tag: str) -> str:
    repo = raw_repo.strip()
    tag = raw_tag.strip()
    if REPO_VAR_RE.match(repo) or repo.lower() == "future-agi/trajectdb":
        repo = "<repo_lower>"
    if VERSION_TAG_VAR_RE.match(tag):
        tag = "<version_tag>"
    return f"ghcr.io/{repo}:{tag}"


def step_can_push(step: dict) -> bool:
    uses = str(step.get("uses", ""))
    with_cfg = step.get("with") or {}
    if "docker/build-push-action" in uses:
        push_val = with_cfg.get("push")
        if push_val is False or str(push_val).strip().lower() == "false":
            return False
        return True
    return True


def collect_ghcr_pushes(workflow_path: pathlib.Path) -> set[str]:
    data = yaml.safe_load(workflow_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        return set()
    jobs = data.get("jobs") or {}
    if not isinstance(jobs, dict):
        return set()

    refs: set[str] = set()
    for job in jobs.values():
        if not isinstance(job, dict):
            continue
        steps = job.get("steps") or []
        if not isinstance(steps, list):
            continue
        for step in steps:
            if not isinstance(step, dict) or not step_can_push(step):
                continue
            for field in ("run", "with"):
                val = step.get(field)
                if not val:
                    continue
                text = val if isinstance(val, str) else yaml.safe_dump(val)
                for match in GHCR_REF_RE.finditer(text):
                    refs.add(normalize_ghcr_ref(match.group(1), match.group(2)))
    return refs


def main(argv: list[str]) -> int:
    workflows_dir = pathlib.Path(argv[1]) if len(argv) > 1 else pathlib.Path(".github/workflows")
    files = sorted(list(workflows_dir.glob("*.yml")) + list(workflows_dir.glob("*.yaml")))
    if not files:
        print(f"ERROR: no workflow files found in {workflows_dir}", file=sys.stderr)
        return 2

    owners: dict[str, list[str]] = {}
    for wf in files:
        for ref in collect_ghcr_pushes(wf):
            owners.setdefault(ref, []).append(wf.name)

    conflicts = {ref: wfs for ref, wfs in sorted(owners.items()) if len(wfs) > 1}
    if conflicts:
        for ref, wfs in conflicts.items():
            print(
                f"ERROR: GHCR reference {ref} can be pushed by multiple workflows: {', '.join(wfs)}",
                file=sys.stderr,
            )
        return 1

    for ref, wfs in sorted(owners.items()):
        print(f"OK: {ref} -> {wfs[0]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
