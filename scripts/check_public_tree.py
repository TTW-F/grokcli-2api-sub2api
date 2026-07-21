#!/usr/bin/env python3
"""Fail when the proposed public worktree contains private artifacts or secrets."""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
ALLOWED_EXAMPLES = {
    ".env.example",
    "grok-build-auth/.env.example",
    "turnstile-solver/.env.example",
}
BLOCKED_NAMES = {
    ".env",
    "auth.json",
    "keys.json",
    "affinity.json",
    "models_cache.json",
}
SECRET_PATTERNS = (
    re.compile(r"AC-[A-Za-z0-9_-]{20,}"),
    re.compile(r"sk-[A-Za-z0-9_-]{20,}"),
    re.compile(r"eyJ[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}"),
    re.compile(r"https?://[^\s/:@]{2,}:[^\s/@]{4,}@[^\s]+"),
    re.compile(
        r"(?i)(?:api[_-]?key|secret|password|token|accessid|sign)\s*[:=]\s*"
        r"[\"']([^\"']{8,})[\"']"
    ),
)
PLACEHOLDERS = (
    "change-me",
    "notareal",
    "sample",
    "example",
    "your-",
    "your_",
    "your ",
    "<token>",
    "${",
    "secrets.",
    "user:pass@host",
    "host:port:user:pass",
    "bootstrap-pass",
)


def candidate_files() -> list[str]:
    result = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=ROOT,
        check=True,
        capture_output=True,
    )
    return [item.decode("utf-8") for item in result.stdout.split(b"\0") if item]


def line_has_secret(line: str) -> bool:
    low = line.lower()
    if any(marker in low for marker in PLACEHOLDERS):
        return False
    return any(pattern.search(line) for pattern in SECRET_PATTERNS)


def main() -> int:
    findings: list[str] = []
    for relative in candidate_files():
        normalized = relative.replace("\\", "/")
        path = ROOT / relative
        if normalized not in ALLOWED_EXAMPLES and path.name.lower() in BLOCKED_NAMES:
            findings.append(f"blocked runtime file: {normalized}")
            continue
        if not path.is_file():
            continue
        try:
            raw = path.read_bytes()
        except OSError as exc:
            findings.append(f"cannot read {normalized}: {exc}")
            continue
        if b"\0" in raw:
            continue
        for line_number, line in enumerate(raw.decode("utf-8", errors="replace").splitlines(), 1):
            if line_has_secret(line):
                findings.append(f"possible secret: {normalized}:{line_number}")

    if findings:
        print("Public-tree check failed:", file=sys.stderr)
        for finding in findings:
            print(f"- {finding}", file=sys.stderr)
        return 1
    print("Public-tree check passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
