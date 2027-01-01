"""Read config.yaml sources + source_links and write CSVs for dim_source.

Reads source metadata from:
  - downloads:   (INSEE/LaPoste/IGN/DGALN/SSMSI datasets)
  - scrapers:    (label sources)
  - custom_parsers: (PDF label source)
  - sources:     (reference/derived/manual/local items)

Produces:
  data_sources/dim_source/sources.csv
  data_sources/dim_source/bridge_model_sources.csv
"""

import csv
from pathlib import Path

import yaml


OUTPUT_DIR = Path(__file__).parent
CONFIG_PATH = OUTPUT_DIR / ".." / ".." / "config.yaml"

SOURCE_TYPES = (
    "download",
    "scrape",
    "pdf",
    "derived",
    "manual",
    "local_generator",
)

DATA_TYPE_TAGS = (
    "administrative",
    "calendar",
    "culture",
    "demographics",
    "economic",
    "environment",
    "equipment",
    "family",
    "geography",
    "heritage",
    "political",
    "safety",
    "social",
    "sport",
    "tourism",
)

SOURCES_COLUMNS = [
    "source_id",
    "source_name",
    "source_label",
    "organization",
    "domain",
    "source_type",
    "data_types",
    "reference_url",
    "license",
    "description",
]

BRIDGE_COLUMNS = ["model_name", "source_id"]


def _source_record(entry: dict, name_key: str) -> dict:
    raw_data_types = entry.get("data_types", [])
    if not isinstance(raw_data_types, list):
        raise ValueError("Source data_types must be a YAML list")
    return {
        "source_id": str(entry.get("source_id", "")),
        "source_name": entry.get(name_key, ""),
        "source_label": entry.get("source_label", ""),
        "organization": entry.get("organization", ""),
        "domain": entry.get("domain", ""),
        "source_type": entry.get("source_type", ""),
        "data_types": "|".join(str(tag) for tag in raw_data_types),
        "reference_url": entry.get("reference_url", ""),
        "license": entry.get("license", ""),
        "description": entry.get("description", ""),
    }


def _validate_source_labels(sources: list[dict]) -> None:
    for source in sources:
        source_id = source["source_id"]
        source_type = source["source_type"]
        if source_type not in SOURCE_TYPES:
            raise ValueError(
                f"Source {source_id} has invalid source_type {source_type!r}; "
                f"expected one of {', '.join(SOURCE_TYPES)}"
            )
        tags = source["data_types"].split("|") if source["data_types"] else []
        if not tags:
            raise ValueError(
                f"Source {source_id} must define a non-empty data_types list"
            )
        unknown = sorted(set(tags) - set(DATA_TYPE_TAGS))
        if unknown:
            raise ValueError(
                f"Source {source_id} has invalid data_types {unknown}; "
                f"expected values from {', '.join(DATA_TYPE_TAGS)}"
            )


def _collect_sources(config: dict) -> list[dict]:
    sources = []

    for entry in config.get("downloads", []):
        sources.append(_source_record(entry, "name"))

    for entry in config.get("scrapers", []):
        sources.append(_source_record(entry, "name"))

    for entry in config.get("custom_parsers", []):
        sources.append(_source_record(entry, "name"))

    for entry in config.get("sources", []):
        sources.append(_source_record(entry, "source_name"))

    source_ids = [s["source_id"] for s in sources]
    if any(not sid for sid in source_ids):
        raise ValueError("Every source must define a non-empty source_id")
    duplicates = sorted({sid for sid in source_ids if source_ids.count(sid) > 1})
    if duplicates:
        raise ValueError(f"Duplicate source_id values in config.yaml: {duplicates}")

    _validate_source_labels(sources)
    sources.sort(key=lambda s: int(s["source_id"]) if s["source_id"].isdigit() else 0)
    return sources


def generate_sources_csv() -> int:
    with CONFIG_PATH.open(encoding="utf-8") as f:
        config = yaml.safe_load(f)

    sources = _collect_sources(config)
    csv_path = OUTPUT_DIR / "sources.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=SOURCES_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(sources)
    print(f"✅ sources.csv: {len(sources)} entries")
    return len(sources)


def generate_bridge_csv() -> int:
    with CONFIG_PATH.open(encoding="utf-8") as f:
        config = yaml.safe_load(f)

    links = config.get("source_links", [])
    rows = []
    for link in links:
        model = link["model"]
        for sid in link["sources"]:
            rows.append({"model_name": model, "source_id": str(sid)})

    csv_path = OUTPUT_DIR / "bridge_model_sources.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=BRIDGE_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    print(f"✅ bridge_model_sources.csv: {len(rows)} entries")
    return len(rows)


if __name__ == "__main__":
    n_src = generate_sources_csv()
    n_bridge = generate_bridge_csv()
    print(f"Done — {n_src} sources, {n_bridge} bridge links")
