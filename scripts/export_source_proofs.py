#!/usr/bin/env python3
"""Export the latest Bronze source proofs to a small JSON snapshot for the blog."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import yaml


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from flows_bronze.shared import audit_db  # noqa: E402
from flows_bronze.shared.proofs import SourceProof  # noqa: E402


DEFAULT_OUTPUT = ROOT / "blog" / "data" / "source_proofs.json"
DEFAULT_CONFIG = ROOT / "config.yaml"
EXCERPT_CHARS = 600


def _excerpt(raw_content: str | None, limit: int) -> str | None:
    if not raw_content:
        return None
    normalized = " ".join(raw_content.split())
    if len(normalized) <= limit:
        return normalized
    if limit <= 1:
        return "…"
    return normalized[: limit - 1].rstrip() + "…"


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def proof_to_snapshot(
    proof: SourceProof,
    source_label: str = "",
    excerpt_chars: int = EXCERPT_CHARS,
) -> dict[str, Any]:
    """Convert a proof record into the public JSON snapshot shape."""
    return {
        "proof_id": proof.proof_id,
        "source_id": proof.source_id,
        "source_name": proof.source_name,
        "source_label": source_label,
        "source_url": proof.source_url,
        "extracted_at": _iso(proof.extracted_at),
        "published_at": _iso(proof.published_at),
        "confidence_hint": proof.confidence_hint,
        "agent_version": proof.agent_version,
        "notes": proof.notes,
        "raw_file_path": proof.raw_file_path,
        "raw_file_sha256": proof.raw_file_sha256,
        "raw_file_media_type": proof.raw_file_media_type,
        "raw_content_excerpt": _excerpt(proof.raw_content, excerpt_chars),
    }


def build_snapshot(
    proofs: list[SourceProof],
    labels: dict[str, str] | None = None,
    excerpt_chars: int = EXCERPT_CHARS,
) -> list[dict[str, Any]]:
    """Return the newest proof per source, ordered by source_id."""
    labels = labels or {}
    latest: dict[int, SourceProof] = {}
    for proof in proofs:
        key = proof.inserted_at or proof.extracted_at
        current = latest.get(proof.source_id)
        current_key = (current.inserted_at or current.extracted_at) if current else None
        if current is None or current_key is None or key > current_key:
            latest[proof.source_id] = proof
    return [
        proof_to_snapshot(
            proof,
            source_label=labels.get(proof.source_name, ""),
            excerpt_chars=excerpt_chars,
        )
        for proof in sorted(latest.values(), key=lambda item: item.source_id)
    ]


def load_source_labels(config_path: Path = DEFAULT_CONFIG) -> dict[str, str]:
    with config_path.open(encoding="utf-8") as stream:
        config = yaml.safe_load(stream) or {}
    labels: dict[str, str] = {}
    for section in ("downloads", "scrapers", "custom_parsers"):
        for entry in config.get(section, []) or []:
            labels[str(entry.get("name", ""))] = str(entry.get("source_label", ""))
    for entry in config.get("sources", []) or []:
        labels[str(entry.get("source_name", ""))] = str(entry.get("source_label", ""))
    return labels


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    args = parser.parse_args(argv)

    proofs = audit_db.list_source_proofs()
    labels = load_source_labels(args.config)
    snapshot = build_snapshot(proofs, labels)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(snapshot, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print(f"Exported {len(snapshot)} source proof(s) → {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
