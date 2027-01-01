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
