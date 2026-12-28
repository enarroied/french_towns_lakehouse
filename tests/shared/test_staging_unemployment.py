"""Tests for flows_staging.staging.staging_unemployment helpers."""

import asyncio
from types import SimpleNamespace

import pandas as pd
from flows_staging.staging import staging_unemployment as unemp


async def _no_sleep(_seconds):
    return None


def test_process_seed_row_retries_when_data_file_missing(monkeypatch, tmp_path):
    calls = 0

    async def fake_download(url, dest, filename):
        nonlocal calls
        calls += 1
        if calls == 1:
            return
        (dest / "base-cc-emploi-pop-active-2008.xls").write_bytes(b"fake")

    def fake_read_excel(path, header, dtype_backend):
        return pd.DataFrame({"CODGEO": ["01001"], "P08_ACT": [10]})

    monkeypatch.setattr(unemp, "_download_file", fake_download)
    monkeypatch.setattr(unemp.pd, "read_excel", fake_read_excel)
    monkeypatch.setattr(unemp, "asyncio", SimpleNamespace(sleep=_no_sleep))

    year_dfs: dict[int, list[pd.DataFrame]] = {}
    row = {
        "year": 2008,
        "url": "https://example.test/archive.zip",
        "format": "xls",
        "scope": "metro",
    }

    asyncio.run(unemp._process_seed_row(row, tmp_path, year_dfs))

    assert calls == 2
    assert year_dfs[2008][0]["year"].tolist() == [2008]
    assert "ACT" in year_dfs[2008][0].columns
