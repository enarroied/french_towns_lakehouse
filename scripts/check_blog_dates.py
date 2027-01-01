#!/usr/bin/env python3
"""Validate publication dates in blog post frontmatter.

Policy:
- ``date`` is the original publication/creation date, immutable once published,
  ISO ``YYYY-MM-DD``. Never ``today`` or ``last-modified``.
- ``date-modified`` is optional, ISO ``YYYY-MM-DD``, and must be >= ``date``.
"""

from __future__ import annotations

import argparse
import re
import subprocess
from datetime import date
from pathlib import Path
from typing import Any

import yaml


ROOT = Path(__file__).resolve().parents[1]
BLOG_DIRS = ("posts", "technical-notes", "source-notes")
ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _frontmatter(text: str) -> dict[str, Any]:
    if not text.startswith("---\n"):
        return {}
    end = text.find("\n---", 4)
    if end == -1:
        return {}
    raw = text[4:end]
    loaded = yaml.load(raw, Loader=yaml.BaseLoader)
    return loaded if isinstance(loaded, dict) else {}


def iter_post_files(root: Path = ROOT) -> list[Path]:
    files: list[Path] = []
    for section in BLOG_DIRS:
        files.extend(sorted((root / "blog" / section).glob("*/index.qmd")))
    return files


def validate_post(path: Path) -> list[str]:
    metadata = _frontmatter(path.read_text(encoding="utf-8"))
    errors: list[str] = []
    if not metadata:
        return [f"{path}: missing or invalid YAML frontmatter"]
    raw_date = metadata.get("date")
    if raw_date is None:
        errors.append(f"{path}: missing required 'date'")
        return errors
    if not isinstance(raw_date, str) or not ISO_DATE.fullmatch(raw_date):
        errors.append(
            f"{path}: 'date' must be explicit ISO YYYY-MM-DD (got {raw_date!r})"
        )
        return errors
    try:
        published = date.fromisoformat(raw_date)
    except ValueError:
        errors.append(f"{path}: invalid calendar date {raw_date!r}")
        return errors

    modified = metadata.get("date-modified")
    if modified is not None:
        if not isinstance(modified, str) or not ISO_DATE.fullmatch(modified):
            errors.append(
                f"{path}: 'date-modified' must be explicit ISO YYYY-MM-DD "
                f"(got {modified!r})"
            )
        else:
            try:
                modified_date = date.fromisoformat(modified)
            except ValueError:
                errors.append(f"{path}: invalid date-modified {modified!r}")
            else:
                if modified_date < published:
                    errors.append(
                        f"{path}: date-modified ({modified}) is before date ({raw_date})"
                    )
    return errors


def validate_all(root: Path = ROOT) -> list[str]:
    errors: list[str] = []
    for path in iter_post_files(root):
        errors.extend(validate_post(path))
    return errors


def date_changes(root: Path, base_ref: str = "HEAD") -> dict[str, tuple[str, str]]:
    """Return {relative_path: (old_date, new_date)} for changed posts."""
    changes: dict[str, tuple[str, str]] = {}
    result = subprocess.run(
        ["git", "diff", "--name-only", base_ref, "--", "blog"],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    )
    for rel in result.stdout.splitlines():
        path = root / rel
        if not path.exists() or path.name != "index.qmd":
            continue
        old_result = subprocess.run(
            ["git", "show", f"{base_ref}:{rel}"],
            cwd=root,
            check=False,
            capture_output=True,
            text=True,
        )
        if old_result.returncode != 0:
            continue
        old_date = _frontmatter(old_result.stdout).get("date")
        new_date = _frontmatter(path.read_text(encoding="utf-8")).get("date")
        if old_date != new_date:
            changes[rel] = (str(old_date), str(new_date))
    return changes


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument(
        "--check-git-diff",
        action="store_true",
        help="Also fail if a changed existing post's immutable 'date' changed.",
    )
    parser.add_argument("--base-ref", default="HEAD")
    parser.add_argument("--allow-date-change", action="append", default=[])
    args = parser.parse_args(argv)

    errors = validate_all(args.root)
    if args.check_git_diff:
        allowed = set(args.allow_date_change)
        for rel, (old, new) in date_changes(args.root, args.base_ref).items():
            if rel not in allowed:
                errors.append(
                    f"{rel}: immutable 'date' changed ({old} -> {new}); "
                    "use 'date-modified' instead"
                )
    for error in errors:
        print(error)
    if errors:
        return 1
    print(f"Blog dates OK ({len(iter_post_files(args.root))} posts checked)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
