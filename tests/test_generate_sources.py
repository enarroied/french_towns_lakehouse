from pathlib import Path

import pytest
import yaml
from data_sources.dim_source import generate_sources


def test_collect_sources_rejects_duplicate_ids():
    config = {
        "downloads": [{"name": "first", "source_id": 1}],
        "sources": [{"source_name": "second", "source_id": 1}],
    }

    with pytest.raises(ValueError, match="Duplicate source_id"):
        generate_sources._collect_sources(config)


def test_repo_config_has_unique_source_ids():
    config_path = Path(__file__).parents[1] / "config.yaml"
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))

    sources = generate_sources._collect_sources(config)
    ids = [source["source_id"] for source in sources]

    assert len(ids) == len(set(ids))
    assert "22" in ids
    assert "27" in ids
    assert "28" in ids
    assert "29" in ids


def test_collect_sources_serializes_labels():
    config = {
        "downloads": [
            {
                "name": "sample",
                "source_id": 99,
                "source_type": "download",
                "data_types": ["social", "economic"],
            }
        ]
    }

    sources = generate_sources._collect_sources(config)

    assert sources[0]["source_type"] == "download"
    assert sources[0]["data_types"] == "social|economic"


def test_collect_sources_rejects_missing_or_invalid_labels():
    base = {
        "name": "sample",
        "source_id": 99,
        "source_type": "download",
        "data_types": ["social"],
    }

    missing_types = {**base, "data_types": []}
    with pytest.raises(ValueError, match="data_types"):
        generate_sources._collect_sources({"downloads": [missing_types]})

    invalid_type = {**base, "source_type": "magic"}
    with pytest.raises(ValueError, match="source_type"):
        generate_sources._collect_sources({"downloads": [invalid_type]})

    invalid_tag = {**base, "data_types": ["unknown-tag"]}
    with pytest.raises(ValueError, match="data_types"):
        generate_sources._collect_sources({"downloads": [invalid_tag]})


def test_repo_config_sources_all_have_valid_labels():
    config_path = Path(__file__).parents[1] / "config.yaml"
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))

    sources = generate_sources._collect_sources(config)

    assert len(sources) == 27
    for source in sources:
        assert source["source_type"] in generate_sources.SOURCE_TYPES
        tags = source["data_types"].split("|")
        assert tags
        assert set(tags) <= set(generate_sources.DATA_TYPE_TAGS)
