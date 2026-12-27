import asyncio
from types import SimpleNamespace

from flows_staging import custom_parsers
from flows_staging import scrapers


class _FakeAsyncScraper:
    def __init__(self, result=True, error: Exception | None = None):
        self.result = result
        self.error = error
        self.run_ids: list[str] = []

    async def run(self, config, run_id):
        self.run_ids.append(run_id)
        if self.error is not None:
            raise self.error
        return self.result


class _FakeParser:
    def __init__(self, result=True, error: Exception | None = None):
        self.result = result
        self.error = error
        self.run_ids: list[str] = []

    def run(self, config, run_id):
        self.run_ids.append(run_id)
        if self.error is not None:
            raise self.error
        return self.result


def test_execute_scraper_passes_run_id(monkeypatch):
    fake = _FakeAsyncScraper(result=True)
    monkeypatch.setattr(scrapers, "import_module", lambda path: fake)
    monkeypatch.setattr(scrapers, "get_config", lambda: {})

    name, result = scrapers._execute_scraper(
        {"name": "demo", "module": "fake.module"}, "run-id-123"
    )

    assert (name, result) == ("demo", True)
    assert fake.run_ids == ["run-id-123"]


def test_execute_scraper_reports_skip_and_error(monkeypatch):
    skipped = _FakeAsyncScraper(result=False)
    monkeypatch.setattr(scrapers, "import_module", lambda path: skipped)
    monkeypatch.setattr(scrapers, "get_config", lambda: {})

    assert scrapers._execute_scraper(
        {"name": "demo", "module": "fake.module"}, "run-id"
    ) == ("demo", False)

    failing = _FakeAsyncScraper(error=RuntimeError("boom"))
    monkeypatch.setattr(scrapers, "import_module", lambda path: failing)
    assert scrapers._execute_scraper(
        {"name": "demo", "module": "fake.module"}, "run-id"
    ) == ("demo", "boom")


def test_execute_parser_passes_run_id(monkeypatch):
    fake = _FakeParser(result=True)
    monkeypatch.setattr(custom_parsers, "import_module", lambda path: fake)
    monkeypatch.setattr(custom_parsers, "get_config", lambda: {})

    name, result = custom_parsers._execute_parser(
        {"name": "parser", "module": "fake.parser"}, "run-id-456"
    )

    assert (name, result) == ("parser", True)
    assert fake.run_ids == ["run-id-456"]


def test_execute_parser_handles_bool_and_errors(monkeypatch):
    skipped = _FakeParser(result=False)
    monkeypatch.setattr(custom_parsers, "import_module", lambda path: skipped)
    monkeypatch.setattr(custom_parsers, "get_config", lambda: {})
    assert custom_parsers._execute_parser(
        {"name": "parser", "module": "fake.parser"}, "run-id"
    ) == ("parser", False)

    failing = _FakeParser(error=ValueError("bad parse"))
    monkeypatch.setattr(custom_parsers, "import_module", lambda path: failing)
    assert custom_parsers._execute_parser(
        {"name": "parser", "module": "fake.parser"}, "run-id"
    ) == ("parser", "bad parse")


def test_run_all_scrapers_uses_audit_db_run_ids(monkeypatch):
    fake = _FakeAsyncScraper(result=True)
    fake_async = SimpleNamespace(run=fake.run)
    monkeypatch.setattr(scrapers, "import_module", lambda path: fake_async)
    monkeypatch.setattr(scrapers, "get_config", lambda: {})
    monkeypatch.setattr(
        scrapers.audit_db,
        "init_run",
        lambda domain, layer, technical_type: "audit-run-id",
    )
    finalizations = []
    monkeypatch.setattr(
        scrapers.audit_db,
        "finalize_run",
        lambda run_id, status, number_files: finalizations.append(
            (run_id, status, number_files)
        ),
    )

    results = asyncio.run(
        scrapers.run_all_scrapers({"scrapers": [{"name": "demo", "module": "x"}]})
    )

    assert results == [{"name": "demo", "success": True, "result": True}]
    assert fake.run_ids == ["audit-run-id"]
    assert finalizations == [("audit-run-id", "SUCCESS", 1)]
