from __future__ import annotations

from pathlib import Path

from scripts import check_blog_dates


def _write_post(root: Path, section: str, slug: str, frontmatter: str) -> Path:
    path = root / "blog" / section / slug / "index.qmd"
    path.parent.mkdir(parents=True)
    path.write_text(f"---\n{frontmatter}---\n\nBody\n", encoding="utf-8")
    return path


def test_valid_dates_pass(tmp_path: Path):
    _write_post(
        tmp_path,
        "posts",
        "valid",
        'title: "Valid"\ndate: 2026-05-14\ndate-modified: 2027-01-01\n',
    )
    assert check_blog_dates.validate_all(tmp_path) == []


def test_today_and_missing_dates_rejected(tmp_path: Path):
    _write_post(tmp_path, "posts", "today", 'title: "Today"\ndate: today\n')
    _write_post(tmp_path, "technical-notes", "missing", 'title: "Missing"\n')
    errors = check_blog_dates.validate_all(tmp_path)
    assert any("explicit ISO YYYY-MM-DD" in error for error in errors)
    assert any("missing required 'date'" in error for error in errors)


def test_modified_before_published_rejected(tmp_path: Path):
    _write_post(
        tmp_path,
        "source-notes",
        "bad-mod",
        'title: "Bad"\ndate: 2026-12-30\ndate-modified: 2026-12-01\n',
    )
    errors = check_blog_dates.validate_all(tmp_path)
    assert any("before date" in error for error in errors)


def test_repo_blog_dates_are_valid():
    assert check_blog_dates.validate_all() == []
