#!/usr/bin/env python3
"""Render the labelled source catalogue and proof cards into a Quarto page.

The page is generated from ``config.yaml`` (source labels and model links) and
the static proof snapshot exported by ``scripts/export_source_proofs.py``.
"""

from __future__ import annotations

import argparse
import html
import json
import sys
from pathlib import Path
from typing import Any

import yaml


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from data_sources.dim_source.generate_sources import _collect_sources  # noqa: E402


DEFAULT_CONFIG = ROOT / "config.yaml"
DEFAULT_PROOFS = ROOT / "blog" / "data" / "source_proofs.json"
DEFAULT_OUTPUT = ROOT / "blog" / "sources" / "index.qmd"


def _esc(value: Any) -> str:
    return html.escape(str(value), quote=True)


def _safe_url(value: str) -> str | None:
    candidate = value.strip()
    if candidate.startswith(("http://", "https://")):
        return candidate
    return None


def _link(value: str, label: str | None = None) -> str:
    text = _esc(label if label is not None else value)
    url = _safe_url(value)
    if url is None:
        return text
    return f'<a href="{_esc(url)}">{text}</a>'


def _badge(text: str, *, muted: bool = False) -> str:
    style = "text-bg-light border" if muted else "text-bg-secondary"
    return f'<span class="badge rounded-pill {style}">{_esc(text)}</span>'


def _load_config(config_path: Path) -> dict[str, Any]:
    with config_path.open(encoding="utf-8") as stream:
        return yaml.safe_load(stream) or {}


def load_catalog(config_path: Path = DEFAULT_CONFIG) -> list[dict[str, Any]]:
    config = _load_config(config_path)
    enabled_by_id: dict[str, bool] = {}
    for section in ("downloads", "scrapers", "custom_parsers", "sources"):
        for entry in config.get(section, []) or []:
            source_id = str(entry.get("source_id", ""))
            enabled_by_id[source_id] = bool(entry.get("enabled", True))

    catalog = _collect_sources(config)
    for source in catalog:
        source["enabled"] = enabled_by_id.get(source["source_id"], True)
    return catalog


def load_models_by_source(config_path: Path = DEFAULT_CONFIG) -> dict[str, list[str]]:
    config = _load_config(config_path)
    models: dict[str, list[str]] = {}
    for link in config.get("source_links", []) or []:
        model = str(link.get("model", ""))
        for source_id in link.get("sources", []) or []:
            models.setdefault(str(source_id), []).append(model)
    return {source_id: sorted(set(names)) for source_id, names in models.items()}


def load_proofs(path: Path = DEFAULT_PROOFS) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    loaded = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, list):
        raise ValueError("Source proof snapshot must be a JSON list")
    return [item for item in loaded if isinstance(item, dict)]


def _source_row(
    source: dict[str, Any],
    models: list[str],
    proof: dict[str, Any] | None,
) -> str:
    source_id = str(source["source_id"])
    name = str(source["source_name"])
    label = str(source["source_label"])
    tags = [tag for tag in str(source.get("data_types", "")).split("|") if tag]
    tag_html = " ".join(_badge(tag, muted=True) for tag in tags) or "—"
    model_html = (
        "<br>".join(f"<code>{_esc(model)}</code>" for model in models)
        if models
        else "—"
    )
    disabled = (
        ' <span class="badge text-bg-warning">disabled</span>'
        if not source.get("enabled", True)
        else ""
    )
    reference_url = str(source.get("reference_url", ""))
    reference = (
        f'<div class="small">{_link(reference_url, "Reference")}</div>'
        if _safe_url(reference_url)
        else ""
    )
    license_text = (
        f'<div class="small text-muted">{_esc(source.get("license", ""))}</div>'
        if source.get("license")
        else ""
    )
    proof_cell = f'<a href="#proof-{_esc(name)}">View proof</a>' if proof else "—"
    return (
        f'<tr data-source-id="{_esc(source_id)}">'
        f"<td><strong>{_esc(label)}</strong>{disabled}<br>"
        f"<code>{_esc(name)}</code>{license_text}{reference}</td>"
        f"<td>{_esc(source.get('organization', ''))}</td>"
        f"<td>{_badge(str(source.get('source_type', '')))}"
        f'<div class="small text-muted">{_esc(source.get("domain", ""))}</div></td>'
        f"<td>{tag_html}</td>"
        f"<td>{model_html}</td>"
        f"<td>{proof_cell}</td>"
        "</tr>"
    )


def _proof_card(
    proof: dict[str, Any],
    catalog_by_name: dict[str, dict[str, Any]],
) -> str:
    name = str(proof.get("source_name", ""))
    label = str(
        proof.get("source_label")
        or catalog_by_name.get(name, {}).get("source_label")
        or name
    )
    source_url = str(proof.get("source_url", ""))
    published = proof.get("published_at")
    published_text = _esc(published) if published else "Not stated by source"
    notes = proof.get("notes")
    notes_row = (
        f'<dt class="col-sm-3">Notes</dt><dd class="col-sm-9">{_esc(notes)}</dd>'
        if notes
        else ""
    )
    excerpt = proof.get("raw_content_excerpt")
    excerpt_html = (
        '<details class="mt-2"><summary>Raw content excerpt</summary>'
        f'<pre class="source-proof-excerpt">{_esc(excerpt)}</pre></details>'
        if excerpt
        else ""
    )
    return (
        f'<div class="card mb-3" id="proof-{_esc(name)}">'
        '<div class="card-body">'
        f'<h3 class="h5 card-title">{_esc(label)} '
        f'<small class="text-muted"><code>{_esc(name)}</code></small></h3>'
        '<dl class="row mb-2">'
        f'<dt class="col-sm-3">Source URL</dt><dd class="col-sm-9">'
        f"{_link(source_url) if _safe_url(source_url) else _esc(source_url)}</dd>"
        f'<dt class="col-sm-3">Extracted</dt><dd class="col-sm-9">'
        f"{_esc(proof.get('extracted_at', ''))}</dd>"
        f'<dt class="col-sm-3">Published</dt><dd class="col-sm-9">'
        f"{published_text}</dd>"
        f'<dt class="col-sm-3">Confidence hint</dt><dd class="col-sm-9">'
        f"{_badge(str(proof.get('confidence_hint', '')))}</dd>"
        f'<dt class="col-sm-3">Agent version</dt><dd class="col-sm-9">'
        f"<code>{_esc(proof.get('agent_version', ''))}</code></dd>"
        f'<dt class="col-sm-3">Raw archive</dt><dd class="col-sm-9">'
        f"<code>{_esc(proof.get('raw_file_path', ''))}</code></dd>"
        f'<dt class="col-sm-3">Media type</dt><dd class="col-sm-9">'
        f"<code>{_esc(proof.get('raw_file_media_type', ''))}</code></dd>"
        f'<dt class="col-sm-3">SHA-256</dt><dd class="col-sm-9">'
        f"<code>{_esc(proof.get('raw_file_sha256', ''))}</code></dd>"
        f"{notes_row}"
        "</dl>"
        f"{excerpt_html}"
        "</div></div>"
    )


def build_page(
    catalog: list[dict[str, Any]],
    models_by_source: dict[str, list[str]],
    proofs: list[dict[str, Any]],
) -> str:
    """Build the generated Quarto source catalogue page."""
    catalog_sorted = sorted(catalog, key=lambda item: int(item["source_id"]))
    by_name = {str(item["source_name"]): item for item in catalog_sorted}
    proofs_by_source = {str(proof.get("source_name")): proof for proof in proofs}
    source_types = sorted({str(item.get("source_type", "")) for item in catalog_sorted})
    rows = "\n".join(
        _source_row(
            source,
            models_by_source.get(str(source["source_id"]), []),
            proofs_by_source.get(str(source["source_name"])),
        )
        for source in catalog_sorted
    )
    count = len(catalog_sorted)
    summary = (
        f"<p><strong>{count} sources</strong> · "
        f"{len(source_types)} source types · "
        f"{len(catalog_sorted) - sum(1 for s in catalog_sorted if s.get('enabled', True))} disabled</p>"
    )
    proof_section = ""
    if proofs:
        cards = "\n".join(
            _proof_card(proof, by_name)
            for proof in sorted(proofs, key=lambda p: int(p.get("source_id", 0)))
        )
        proof_section = (
            "\n\n## Source proofs\n\n"
            "Each card records the latest archived Bronze proof for a source: "
            "where it came from, when it was extracted, how confident the "
            "extractor is, and where the immutable raw file lives.\n\n"
            f"{cards}\n"
        )

    return f"""---
title: "Data Sources"
page-layout: full
---

Every dataset used in the lakehouse is listed below with its producer, source
type, thematic data-type labels, license, the models that consume it, and its
latest source proof. See [Source Notes](../source-notes/index.qmd) for
provenance and change posts, and
[`config.yaml`](https://github.com/enarroied/french_towns_lakehouse/blob/master/config.yaml)
for the machine-readable registry.

{summary}

<div class="table-responsive">
<table class="table table-sm table-hover source-catalog">
<thead>
<tr>
<th>Source</th>
<th>Producer</th>
<th>Type</th>
<th>Data types</th>
<th>Used by</th>
<th>Proof</th>
</tr>
</thead>
<tbody>
{rows}
</tbody>
</table>
</div>
{proof_section}"""


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--proofs", type=Path, default=DEFAULT_PROOFS)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args(argv)

    catalog = load_catalog(args.config)
    models = load_models_by_source(args.config)
    proofs = load_proofs(args.proofs)
    page = build_page(catalog, models, proofs)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(page, encoding="utf-8")
    print(f"Rendered {len(catalog)} sources → {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
