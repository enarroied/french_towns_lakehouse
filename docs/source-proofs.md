# Bronze source proofs

A **source proof** records how a raw source artefact was extracted and where
its immutable copy lives. Proofs are stored at the Bronze boundary so every
derived value can be traced back to the exact document or response it came
from.

The schema is documented here, mirrored in the machine-readable JSON Schema
[`flows_bronze/schemas/source_proof.schema.json`](../flows_bronze/schemas/source_proof.schema.json),
and implemented in PostgreSQL table `audit.source_proof` plus the raw file
archive under MinIO `evidence-archive`.

## Schema

| Field | Type | Required | Description |
|---|---|---|---|
| `proof_id` | UUID | yes | Stable identifier for the proof record |
| `source_id` | integer | yes | Source ID from `config.yaml` / `dim_source.id` |
| `source_name` | string | yes | Short source name (e.g. `ville_sportive`) |
| `source_url` | string | yes | Exact `http(s)` URL or reference page where the source came from |
| `extracted_at` | timestamp with time zone | yes | UTC time the extraction ran |
| `published_at` | timestamp with time zone | nullable | Publication date **only when stated by the source**; never guessed |
| `raw_content` | text | nullable | Extracted text/HTML content used for ingestion |
| `raw_file_path` | string | yes | Full `s3://<bucket>/proofs/...` path to the archived raw file |
| `raw_file_sha256` | string | yes | SHA-256 digest of the archived file |
| `raw_file_media_type` | string | yes | MIME type (e.g. `application/pdf`, `text/html`) |
| `confidence_hint` | enum | yes | `high`, `medium`, or `low` — a qualitative extraction hint, not a statistical probability |
| `agent_version` | string | yes | Version of the parser/scraper/agent, e.g. `parse_ville_sportive@1.0.0` |
| `notes` | text | nullable | Caveats, assumptions, and extraction notes |
| `run_id` | UUID | nullable | Flow run that produced the proof, when applicable |
| `inserted_at` | timestamp with time zone | system | When the proof row was written |

Duplicate extractions with the same `(source_id, raw_file_sha256, agent_version)`
are ignored, so rerunning a flow is idempotent. Bump `agent_version` whenever
the extraction logic or prompt changes.

## Raw file archive

Raw files are stored under a content-addressed, immutable key:

```
s3://evidence-archive/proofs/<source_name>/<sha256>_<filename>
```

- `evidence-archive` is the configured evidence bucket (`config.yaml` → `buckets.evidence_archive`).
- `proofs/` separates source proofs from previous staging-file versions,
  which use the existing folder-mirrored archive layout.
- Files are never modified in place. A changed source gets a new hash/path and
  a new proof row.

Only metadata is committed to the blog snapshot; raw archives themselves stay
inside MinIO and are referenced by path.

## Example: Ville Active et Sportive

`flows_bronze/custom_parsers/parse_ville_sportive.py` records a proof whenever
it successfully parses the 2025 Palmarès PDF:

- `source_id`: `19` (`ville_sportive`)
- `source_url`: `https://www.ville-active-et-sportive.com/`
- `raw_file_path`: `s3://evidence-archive/proofs/ville_sportive/<sha256>_2025-palmares.pdf`
- `raw_content`: the PDF's extracted text layer
- `published_at`: `NULL` — the document does not state a publication date;
  the PDF metadata modification date is recorded as a note rather than
  treated as publication
- `confidence_hint`: `medium` — native PDF text extraction with column-layout
  heuristics
- `agent_version`: `parse_ville_sportive@1.0.0`

## Adding proofs to another source

Use `flows_bronze.shared.proofs.record_source_proof` after the source has been
successfully retrieved and validated:

```python
from flows_bronze.shared.proofs import record_source_proof

record_source_proof(
    source_id=19,
    source_name="ville_sportive",
    source_url="https://www.ville-active-et-sportive.com/",
    file_path=raw_pdf_path,
    confidence_hint="medium",
    agent_version="parse_ville_sportive@1.0.0",
    evidence_bucket=evidence_bucket,
    minio_client=minio_client,
    raw_content=extracted_text,
    published_at=None,
    notes="Native PDF text extraction",
    run_id=run_id,
)
```

Run `audit_db.migrate()` (called by Prefect `preflight`) once to create the
audit table.

## Publish proofs on the blog

The public blog uses a small exported JSON snapshot so the site build never
needs PostgreSQL or MinIO:

```bash
uv run python scripts/export_source_proofs.py
uv run python scripts/render_source_index.py
bash scripts/render_blog.sh
```

The generated page is `blog/sources/index.qmd` (`/sources/` on the site). It
lists all sources with producer, source type, data-type labels, license,
consumer models, and the latest proof card with an excerpt of `raw_content`.

## Source labels

Every source in `config.yaml` declares two facets in addition to its producer
(`organization`):

- `source_type`: one of `download`, `scrape`, `pdf`, `derived`, `manual`,
  `local_generator`.
- `data_types`: one or more thematic tags such as `social`, `economic`,
  `political`, `sport`, `demographics`, `geography`, `culture`, `safety`.

`data_sources/dim_source/generate_sources.py` serializes these labels to
`data_types` as a pipe-delimited string (`social|economic`) and propagates
them to the `dim_source` dimension.
