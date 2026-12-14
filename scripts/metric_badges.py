"""Shared SVG metrics for the offline brand generator and the metrics workflow."""

import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
TEST_ATTRIBUTE = re.compile(r"^\s*#\[(?:tokio::)?test\b", re.MULTILINE)


def render_test_badge(root: Path = ROOT) -> str:
    """Count attribute lines, including ignored tests. This measures source only."""
    count = sum(
        len(TEST_ATTRIBUTE.findall(path.read_text(encoding="utf-8")))
        for tree in ("src", "tests")
        for path in (root / tree).rglob("*.rs")
    )
    return make_r16_svg_badge("rust source", f"{count:,} test attributes", "#8FB0FF")


def write_test_badge(metrics_dir: Path, root: Path = ROOT) -> Path:
    metrics_dir.mkdir(parents=True, exist_ok=True)
    path = metrics_dir / "tests.svg"
    path.write_text(render_test_badge(root), encoding="utf-8")
    return path


def make_r16_svg_badge(label: str, value: str, dot_hex: str = "#4F7BFF", val_hex: str = "#F4F6FA") -> str:
    lw = max(62, int(len(label) * 7.1 + 20))
    vw = max(72, int(len(value) * 7.1 + 30))
    tw = lw + vw
    lx = lw / 2.0
    dot_cx = lw + 12.0
    vx = lw + 20.0 + (vw - 24.0) / 2.0
    return f"""<svg xmlns="http://www.w3.org/2000/svg" width="{tw}" height="24" role="img" aria-label="{label}: {value}">
  <title>{label}: {value}</title>
  <defs>
    <clipPath id="r"><rect width="{tw}" height="24" rx="6" fill="#fff"/></clipPath>
  </defs>
  <g clip-path="url(#r)">
    <rect width="{lw}" height="24" fill="#0C0F19"/>
    <rect x="{lw}" width="{vw}" height="24" fill="#10141F"/>
    <line x1="{lw}" y1="0" x2="{lw}" y2="24" stroke="rgba(255,255,255,0.08)" stroke-width="1"/>
  </g>
  <rect x="0.5" y="0.5" width="{tw - 1}" height="23" rx="5.5" fill="none" stroke="rgba(255,255,255,0.14)" stroke-width="1"/>
  <circle cx="{dot_cx:.1f}" cy="12" r="2.5" fill="{dot_hex}"/>
  <g text-anchor="middle" font-family="JetBrains Mono,ui-monospace,SFMono-Regular,Menlo,monospace" font-size="11" font-weight="500">
    <text x="{lx:.1f}" y="15.5" fill="#8A90A0">{label}</text>
    <text x="{vx:.1f}" y="15.5" fill="{val_hex}">{value}</text>
  </g>
</svg>
"""


if __name__ == "__main__":
    print(write_test_badge(ROOT / "docs/assets/metrics"))
