#!/usr/bin/env python3
"""Refresh marked sections from the SQL validator, system tables and DDL protections."""

import argparse
from collections import defaultdict
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
SQL = (ROOT / "src/query/executor.rs").read_text()
ENGINE = (ROOT / "src/engine.rs").read_text()


def function(source, name):
    # These top-level functions each close with a brace at column zero.
    return source.split(f"fn {name}(", 1)[1].split("\n}", 1)[0]


def identifiers(arms):
    names = re.findall(r'"(\w+)"', arms)
    if not names or re.sub(r'"\w+"|[\s|,]', "", arms):
        raise ValueError(f"unexpected registry syntax: {arms}")
    return names


def labels(names):
    return ", ".join(f"`{name}`" for name in names)


def registry_names(registry):
    arms = function(SQL, registry).split("name,", 1)[1].rsplit(")", 1)[0]
    return identifiers(re.sub(r"//[^\n]*", "", arms))


def missing_functions():
    # Keep the porting checklist synchronized as the scalar validator grows.
    names = set(registry_names("is_known_scalar_function"))
    alternatives = [
        (["toYear", "toMonth", "date_part"], "Use `EXTRACT(YEAR FROM ts)` or `EXTRACT(MONTH FROM ts)`."),
        (["dateAdd"], "Use `addDays` or timestamp arithmetic with `INTERVAL`."),
        (["toTypeName"], "Inspect `DESCRIBE` or ClickHouse HTTP JSON metadata."),
        (["log2"], "Use `ln(x) / ln(2)`."),
        (["log"], "Use `ln(x)` for a natural logarithm."),
        (["exp"], "Compute the exponential in the client."),
    ]
    lines = []
    for group, replacement in alternatives:
        missing = [name for name in group if name.upper() not in names]
        if missing:
            lines.append(f"| {labels(missing)} | {replacement} |")
    if not lines:
        return ""
    return "\n".join(["| Missing single-node function | Alternative |", "| --- | --- |", *lines])


def function_index():
    lines = []
    for title, registry in [
        ("Scalar functions", "is_known_scalar_function"),
        ("Aggregate functions", "is_known_agg_function"),
        ("Materialized view states", "is_mv_state_function"),
        ("Window functions", "is_known_window_function"),
    ]:
        groups = defaultdict(list)
        for name in sorted(registry_names(registry)):
            groups[name[0]].append(name)
        lines += [f"## {title}", "", "| Initial | Names |", "| --- | --- |"]
        lines += [f"| {key} | {labels(names)} |" for key, names in groups.items()]
        lines.append("")
    return "\n".join(lines).strip()


def systems():
    source = function(SQL, "materialize_system_table")
    matches = re.findall(r'"(\w+)" => \{\s*let cols = vec!\[(.*?)\];', source, re.S)
    tables = {name: identifiers(arms.replace(".into()", "")) for name, arms in matches}
    if list(tables) != re.findall(r'^        "(\w+)" => \{', source, re.M) or not tables:
        raise ValueError("system table registry changed shape")
    return tables


def system_index():
    tables = systems()
    lines = [f"The executor defines **{len(tables)} virtual tables**.",
             "", "| Table | Columns in result order |", "| --- | --- |"]
    lines += [f"| `system.{name}` | {labels(cols)} |" for name, cols in tables.items()]
    return "\n".join(lines)


def protected_columns():
    source = function(ENGINE, "is_core_builtin_column")
    lines = ["| Table | Names protected from extension DDL |", "| --- | --- |"]
    for table in ("spans", "scores"):
        arms = source.split(f'"{table}" => matches!(', 1)[1].split("low.as_str(),", 1)[1]
        lines.append(f"| `{table}` | {labels(identifiers(arms.split(')', 1)[0]))} |")
    return "\n".join(lines)


def generate(write=False):
    stale = []
    for path, content in [
        ("sql/function-index.md", function_index()),
        ("reference/system-tables.md", system_index()),
        ("reference/unsupported-sql.md", missing_functions()),
        ("reference/built-in-tables.md", protected_columns()),
    ]:
        page = DOCS / path
        old = page.read_text()
        before, rest = old.split("<!-- generated-sql -->")
        _, after = rest.split("<!-- /generated-sql -->")
        updated = f"{before}<!-- generated-sql -->\n\n{content}\n\n<!-- /generated-sql -->{after}"
        if old != updated:
            stale.append(path)
            if write:
                page.write_text(updated)
    if stale and not write:
        raise SystemExit(f"{stale} stale. Run python3 scripts/generate_sql_reference.py --write")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    generate(parser.parse_args().write)
