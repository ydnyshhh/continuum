"""Verify local navigation in the offline documentation entry points."""

import re
from pathlib import Path
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
ENTRY_POINTS = (
    "README.md",
    "docs/getting-started.md",
    "docs/reference/public-api.md",
    "docs/architecture/release-alpha.md",
    "docs/architecture/adr/0044-alpha-maintenance-boundaries.md",
    "docs/architecture/adr/0046-deepseek-canary-profile.md",
    "docs/architecture/adr/0047-bind-canary-cuts-inside-campaign.md",
    "docs/integrations/prime-inference.md",
    "docs/research/experiments/live-credit-assignment/protocol.md",
    "docs/research/experiments/live-credit-assignment/reproduce.md",
    "docs/research/experiments/live-credit-assignment/deepseek-canary/protocol.md",
)
LINK = re.compile(r"\]\(([^\s)]+)\)")


def verify(root: Path) -> int:
    checked = 0
    for relative in ENTRY_POINTS:
        document = root / relative
        for match in LINK.finditer(document.read_text(encoding="utf-8")):
            link = urlsplit(match.group(1))
            if link.scheme in {"https", "http"}:
                continue
            if link.scheme or link.netloc:
                raise ValueError(f"unsupported documentation link in {relative}")
            target = (document.parent / unquote(link.path)).resolve() if link.path else document
            if not target.is_relative_to(root) or not target.exists():
                raise ValueError(f"unresolved local documentation link in {relative}: {link.path}")
            checked += 1
    return checked


if __name__ == "__main__":
    print(f"Verified {verify(ROOT)} local documentation links in {len(ENTRY_POINTS)} entry points.")
