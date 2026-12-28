import asyncio
from types import SimpleNamespace

from flows_staging.staging import staging_current_labels as labels


class _FakeModule:
    def __init__(self, result=True, error: Exception | None = None):
        self.result = result
        self.error = error
        self.calls: list[tuple[dict, str]] = []

    async def run(self, config, run_id):
        self.calls.append((config, run_id))
        if self.error is not None:
            raise self.error
        return self.result


def _patch_flow(monkeypatch, scrapers):
    config = {"scrapers": scrapers}
    monkeypatch.setattr(labels, "preflight", lambda: None)
    monkeypatch.setattr(labels, "init_run", lambda **kwargs: "run-id")
    monkeypatch.setattr(labels, "get_config", lambda: config)
    monkeypatch.setattr(labels, "get_scrapers", lambda: scrapers)
    finalized = []
    monkeypatch.setattr(
        labels,
        "finalize_run",
        lambda **kwargs: finalized.append(kwargs),
    )
    return finalized


def test_all_scrapers_succeed_then_success(monkeypatch):
    scrapers = [
        {"name": "a", "module": "mod.a", "enabled": True},
        {"name": "b", "module": "mod.b", "enabled": True},
    ]
    finalized = _patch_flow(monkeypatch, scrapers)
    modules = {
        "mod.a": _FakeModule(result=True),
        "mod.b": _FakeModule(result=False),
    }
    monkeypatch.setattr(labels, "import_module", lambda path: modules[path])

    asyncio.run(labels._staging_current_labels_impl())

    assert modules["mod.a"].calls[0][1] == "run-id"
    assert modules["mod.b"].calls[0][1] == "run-id"
    assert finalized == [{"run_id": "run-id", "status": "SUCCESS", "number_files": 1}]


def test_failed_scraper_does_not_stop_others(monkeypatch):
    scrapers = [
        {"name": "broken", "module": "mod.broken", "enabled": True},
        {"name": "good", "module": "mod.good", "enabled": True},
    ]
    finalized = _patch_flow(monkeypatch, scrapers)
    modules = {
        "mod.broken": _FakeModule(error=RuntimeError("HTTP 404")),
        "mod.good": _FakeModule(result=True),
    }
    monkeypatch.setattr(labels, "import_module", lambda path: modules[path])

    asyncio.run(labels._staging_current_labels_impl())

    assert modules["mod.good"].calls
    assert finalized == [{"run_id": "run-id", "status": "FAILED", "number_files": 1}]


def test_import_error_is_isolated(monkeypatch):
    scrapers = [
        {"name": "missing", "module": "mod.missing", "enabled": True},
        {"name": "good", "module": "mod.good", "enabled": True},
    ]
    finalized = _patch_flow(monkeypatch, scrapers)
    good = _FakeModule(result=True)

    def fake_import(path):
        if path == "mod.missing":
            raise ImportError("not found")
        return good

    monkeypatch.setattr(labels, "import_module", fake_import)

    asyncio.run(labels._staging_current_labels_impl())

    assert good.calls
    assert finalized == [{"run_id": "run-id", "status": "FAILED", "number_files": 1}]


def test_disabled_scrapers_are_skipped(monkeypatch):
    scrapers = [
        {"name": "off", "module": "mod.off", "enabled": False},
        {"name": "on", "module": "mod.on", "enabled": True},
    ]
    finalized = _patch_flow(monkeypatch, scrapers)
    on = _FakeModule(result=True)
    monkeypatch.setattr(
        labels,
        "import_module",
        lambda path: SimpleNamespace(run=on.run) if path == "mod.on" else None,
    )

    asyncio.run(labels._staging_current_labels_impl())

    assert on.calls
    assert finalized == [{"run_id": "run-id", "status": "SUCCESS", "number_files": 1}]
