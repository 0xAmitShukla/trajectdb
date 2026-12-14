#!/usr/bin/env python3
"""Check site coverage and source references that MkDocs cannot validate."""
from collections import Counter
from functools import cache
import json
from pathlib import Path
import re
import sys
from urllib.parse import unquote, urlsplit

if __package__:
    from .generate_cli_docs import command_specs
    from .metric_badges import render_test_badge
else:
    from generate_cli_docs import command_specs
    from metric_badges import render_test_badge

import markdown
from mkdocs.config import load_config
from mkdocs.structure.files import get_files

REPO = "https://github.com/future-agi/trajectdb/"
# Match the target itself to cover inline Markdown, link definitions, autolinks
# and HTML anchors, including optional titles and angle-bracket destinations.
REPO_TARGET = re.compile(re.escape(REPO) + r"""(?:blob|tree)/[^\s<>"'`)\]]+""")
SNIPPET = re.compile(r'^\s*--8<--\s+"([^"]+)"\s*$', re.M)
SLOGANS = re.compile(
    r"\b(alien|lightyears?|undisputed|world.s best|grand slam|undefeated|"
    r"world-first|fastest|unbeatable|crushes|moat|fortune-50|revolutionary)\b"
    r"|(?:^|[\s*(|])#1(?:[\s*)|]|$)", re.I)
HEADING = re.compile(r"^#{1,6} .*\bv?1\.\d+(?:\.\d+)?\b", re.I)
FENCE = re.compile(r"^\s*(`{3,}|~{3,})")
TAG = re.compile(r"^<!-- (test(?: pg)?|illustrative) -->$")
CLI_FLAG = re.compile(r"(?<![\w-])--[a-z][a-z0-9-]*")
# postgresql-cdc.md names these only to say pg-mirror has no such flag.
PG_MIRROR_ABSENT = {"--pg-password"}
BENCH_ARTIFACT = re.compile(r"\]\((?:" + re.escape(REPO) + r"blob/main/)?(benchmarks/[^)\s]+\.json)\)")


def pages(items):
    for item in items:
        if isinstance(item, dict):
            yield from pages(item.values())
        elif isinstance(item, list):
            yield from pages(item)
        else:
            yield item


@cache
def line_count(path):
    with path.open("rb") as file:
        return sum(1 for _ in file)


def check_configuration_tables(source):
    # A three-cell delimiter under a four-cell header silently becomes prose.
    # Check both rendering and the number of options, including repeated names.
    html = markdown.markdown(source, extensions=["tables", "attr_list", "fenced_code"])
    headers = len(re.findall(r"^\| Flag \|", source, re.M))
    flags = len(re.findall(r"^\| `-[\w-]+` \|", source, re.M))
    if not headers or html.count("<th>Flag</th>") != headers:
        yield "configuration.md: one or more CLI option tables did not render"
    if not flags or len(re.findall(r"<td><code>-[\w-]+</code></td>", html)) != flags:
        yield "configuration.md: CLI option cells missing from rendered tables"


def check_repo_links(path, line, where):
    for match in REPO_TARGET.finditer(line):
        target = match[0]
        link = urlsplit(target[len(REPO):])
        parts = link.path.split("/", 2)
        if len(parts) != 3:
            yield f"{where}: incomplete repository target {target}"
            continue
        _, revision, relative = parts
        dest = Path(unquote(relative))
        if revision == "main" and not dest.exists():
            yield f"{where}: missing repository target {target}"
        if not link.fragment.startswith("L"):
            continue
        # A historical revision need not be present in a shallow clone.
        # Check its fragment syntax and order, but only bound current sources.
        span = re.fullmatch(r"L([1-9]\d*)(?:-L([1-9]\d*))?", link.fragment)
        if not span or int(span[1]) > int(span[2] or span[1]):
            yield f"{where}: invalid source line range {target}"
        elif revision == "main":
            if path != Path("docs/reference/limits.md"):
                yield f"{where}: link to the file or pin a revision instead of using a main-branch line number"
            if dest.is_file() and int(span[2] or span[1]) > line_count(dest):
                yield f"{where}: invalid source line range {target}"


def check_page(path, *, links_only=False):
    source = path.read_text()
    if path == Path("docs/reference/configuration.md"):
        yield from check_configuration_tables(source)
    previous = ""
    fence = None
    for lineno, line in enumerate(source.splitlines(), 1):
        where = f"{path}:{lineno}"
        if fence:
            if line.strip() == fence:
                fence = None
            continue
        if opening := FENCE.match(line):
            if not links_only and not TAG.fullmatch(previous):
                yield f"{where}: untagged example"
            fence = opening[1]
            continue
        previous = line.strip()
        yield from check_repo_links(path, line, where)
        if links_only:
            continue
        prose = re.sub(r"`[^`]*`|\]\([^)]+\)", "", line)
        # The project README keeps the owner's own wording and headings; the style rules
        # below apply to the documentation pages only. Its links, anchors, examples and
        # same-VM benchmark rows are still checked.
        if path != Path("README.md") and SLOGANS.search(prose):
            yield f"{where}: review promotional language"
        if (path != Path("README.md") and "benchmarks" not in path.parts
                and "releases" not in path.parts and HEADING.match(line)):
            yield f"{where}: move version history to release notes"
        for target in re.findall(r"\]\(([^) ]+)\)", line):
            if path == Path("README.md") and not urlsplit(target).scheme:
                link = urlsplit(target)
                dest = Path(unquote(link.path)) if link.path else path
                if not dest.exists():
                    yield f"{where}: missing README target {target}"
                elif link.fragment and dest.is_file():
                    html = markdown.markdown(dest.read_text(), extensions=["toc", "attr_list", "fenced_code"])
                    if f'id="{link.fragment}"' not in html:
                        yield f"{where}: missing README anchor {target}"
    if fence and not links_only:
        yield f"{path}: unterminated example"


def check_same_vm_benchmarks():
    # README same-VM rows must quote storage and load or ingest figures from their artifacts.
    def gib_and_load(stats):
        secs = stats["load_secs"]
        return [f"{stats['disk_bytes'] / 2**30:.2f} GiB",
                "load not captured (`null`)" if secs is None else f"{secs:.2f} s load"]

    def stored_and_ingest(stats):
        return [f"{stats['stored_gb']} GB (`{stats['compression_ratio']}x`)",
                f"{stats['ingest_elapsed_secs']:.1f} s ingest"]

    clickbench = "benchmarks/clickbench/gcp_100m_n2d_standard_32.json"
    tpch = "benchmarks/tpch/gcp_sf10_n2d_standard_32.json"
    multi_agent = "benchmarks/prod_200x_suite/gcp_1m_hot_n2d_standard_32.json"
    data = json.loads(Path(clickbench).read_text())
    expected = {clickbench: (gib_and_load(data), gib_and_load(data["summary"]["duckdb_2_0_1_same_vm"]))}
    summary = json.loads(Path(tpch).read_text())["summary"]
    expected[tpch] = (gib_and_load(summary["trajectdb"]), gib_and_load(summary["duckdb_2_0_1_same_vm"]))
    storage = json.loads(Path(multi_agent).read_text())["tco"]["measured_storage"]
    expected[multi_agent] = (stored_and_ingest(storage["traject_hot"]), stored_and_ingest(storage["ch_hot"]))
    seen = set()
    for lineno, line in enumerate(Path("README.md").read_text().splitlines(), 1):
        cells = line.split("|")
        if not line.startswith("|") or len(cells) < 7:
            continue
        for artifact in BENCH_ARTIFACT.findall(cells[1]):
            if artifact not in expected:
                continue
            seen.add(artifact)
            trajectdb, comparator = expected[artifact]
            for side, cell, strings in (("TrajectDB", cells[5], trajectdb), ("comparator", cells[6], comparator)):
                for text in strings:
                    if text not in cell:
                        yield f"README.md:{lineno}: {artifact} {side} missing '{text}'"
    for artifact in sorted(expected.keys() - seen):
        yield f"README.md: no same-VM table row links {artifact}"


def check_pg_mirror_flags():
    spec = next(s for s in command_specs() if s[0] == "pg-mirror")
    known = set(spec[2]) | set(spec[3])
    reference = Path("docs/interfaces/cli-reference.md").read_text()
    heading = "## PostgreSQL mirror {#pg-mirror}"
    if heading not in reference:
        yield "docs/interfaces/cli-reference.md: missing the pg-mirror section"
        return
    section = reference.split(heading, 1)[1].split("\n## ", 1)[0]
    guide = Path("docs/guides/postgresql-cdc.md").read_text()
    for where, text in (("docs/interfaces/cli-reference.md#pg-mirror", section),
                        ("docs/guides/postgresql-cdc.md", guide)):
        for flag in sorted(set(CLI_FLAG.findall(text)) - known - PG_MIRROR_ABSENT):
            yield f"{where}: {flag} is not a pg-mirror flag"
    for flag in sorted(PG_MIRROR_ABSENT & known):
        yield f"docs/guides/postgresql-cdc.md: says pg-mirror has no {flag}, but the parser accepts it"


def check_cache_drop_labels():
    # A table row whose artifact records no cache drop must not label its figures cold.
    for page in (Path("README.md"), Path("docs/benchmarks/results-summary.md")):
        for lineno, line in enumerate(page.read_text().splitlines(), 1):
            if not line.startswith("|"):
                continue
            for artifact in BENCH_ARTIFACT.findall(line):
                if not Path(artifact).is_file():
                    continue
                data = json.loads(Path(artifact).read_text())
                targets = data.get("targets") if isinstance(data, dict) else None
                if not isinstance(targets, dict):
                    continue
                drops = [t["caches_dropped"] for t in targets.values()
                         if isinstance(t, dict) and "caches_dropped" in t]
                if drops and all(d == [] for d in drops) and re.search(r"(?i:\bcold\b)|\bYes\b", line):
                    yield f"{page}:{lineno}: {artifact} records no cache drop; do not label the row cold or Yes"


# Pages on which every figure must appear as a number token in a linked artifact under
# benchmarks/ (thousands separators ignored). This checks presence, not the key it came from.
ARTIFACT_BACKED_PAGES = (Path("docs/benchmarks/multi-agent-scale-vs-clickhouse.md"),)
# A figure starts a token, so P50, n2d, A1 and names such as gcp_1m are not figures.
FIGURE = re.compile(r"(?<![\w.])\d+(?:\.\d+)?")


def check_artifact_backed_figures():
    # A figure that no committed artifact contains is removed, not kept without a source.
    for page in ARTIFACT_BACKED_PAGES:
        source = page.read_text()
        artifacts = sorted(set(BENCH_ARTIFACT.findall(source)))
        if not artifacts:
            yield f"{page}: links no committed benchmark artifact"
        known = set()
        for artifact in artifacts:
            if not Path(artifact).is_file():
                yield f"{page}: linked artifact {artifact} is not committed"
                continue
            known.update(re.findall(r"\d+(?:\.\d+)?", Path(artifact).read_text()))
        fence = None
        for lineno, line in enumerate(source.splitlines(), 1):
            if fence:
                if line.strip() == fence:
                    fence = None
                continue
            if opening := FENCE.match(line):
                fence = opening[1]
                continue
            # Ignore link targets and ordered-list numbers, then drop thousands separators.
            prose = re.sub(r"\]\([^)]*\)", "]", line)
            prose = re.sub(r"^\s*\d+\.\s", "", prose)
            prose = re.sub(r"(?<=\d),(?=\d{3}(?!\d))", "", prose)
            for figure in FIGURE.findall(prose):
                if figure not in known:
                    yield f"{page}:{lineno}: {figure} is not in a linked artifact under benchmarks/"


def check():
    config = load_config(config_file="mkdocs.yml")
    nav = Counter(pages(config.nav))
    expected = {file.src_uri for file in get_files(config).documentation_pages()}
    for path in sorted(expected - nav.keys()):
        yield f"docs/{path}: missing from nav and exclude_docs"
    for path, count in nav.items():
        if count != 1 or path not in expected:
            yield f"docs/{path}: duplicate or missing navigation target"
    site_pages = {Path("README.md"), *(Path("docs") / p for p in expected)}
    for file in sorted(site_pages):
        yield from check_page(file)
    yield from check_same_vm_benchmarks()
    # Apply link checks to the sources behind published includes as well as
    # excluded pages and deploy READMEs, without treating their code as tests.
    extra = set(Path("docs").rglob("*.md")) | set(Path("deploy").rglob("README.md"))
    for page in site_pages:
        extra.update(Path(item) for item in SNIPPET.findall(page.read_text()))
    for file in sorted(extra - site_pages):
        if file.is_file():
            yield from check_page(file, links_only=True)
        else:
            yield f"{file}: missing snippet source"
    if Path("docs/assets/metrics/tests.svg").read_text() != render_test_badge():
        yield "tests.svg: regenerate source count with python3 scripts/metric_badges.py"
    yield from check_pg_mirror_flags()
    yield from check_cache_drop_labels()
    yield from check_artifact_backed_figures()
    chart = Path("deploy/helm/trajectdb/templates/prometheusrule.yaml").read_text()
    slugs = set(re.findall(r'runbook_url: "\{\{ \$runbook \}\}/([\w-]+)/?"', chart))
    if not slugs:
        yield "chart: no alert URLs found"
    for slug in sorted(slugs):
        if f"operations/alerts/{slug}.md" not in nav:
            yield f"chart: missing runbook {slug}"


if __name__ == "__main__":
    errors = list(check())
    for error in errors:
        print(error, file=sys.stderr)
    raise SystemExit(bool(errors))
