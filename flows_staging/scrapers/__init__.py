import asyncio
import logging
from importlib import import_module
from typing import Any

from flows_staging.shared import audit_db
from flows_staging.shared import get_config
from flows_staging.shared.audit import finalize_run
from flows_staging.shared.audit import init_run
from flows_staging.shared.audit import preflight
from prefect import flow
from prefect import task


logger = logging.getLogger(__name__)


async def run_all_scrapers(config: dict[str, Any]) -> list[dict[str, Any]]:
    """Run all enabled scrapers from config."""
    results = []
    enabled = [s for s in config.get("scrapers", []) if s.get("enabled", True)]

    for scraper in enabled:
        run_id = audit_db.init_run(
            domain="labels", layer="STAGING", technical_type="SCRAPER"
        )
        result = await run_single_scraper_async(scraper, run_id)
        if result["success"]:
            audit_db.finalize_run(run_id, "SUCCESS", 1 if result["result"] else 0)
        else:
            audit_db.finalize_run(run_id, "FAILED", 0)
        results.append(result)

    return results


async def run_single_scraper_async(scraper: dict, run_id: str) -> dict[str, Any]:
    """Run a single scraper asynchronously and return result dict."""
    name = scraper["name"]
    module = import_module(scraper["module"])
    config = get_config()

    try:
        staged = await module.run(config, run_id)
        if not staged:
            logger.info("⏭️ %s skipped (no changes)", name)
            return {"name": name, "success": True, "result": None}
        logger.info("✅ %s staged", name)
        return {"name": name, "success": True, "result": True}
    except Exception as exc:
        logger.error("❌ %s failed: %s", name, exc)
        return {"name": name, "success": False, "error": str(exc)}


def _execute_scraper(scraper: dict, run_id: str) -> tuple[str, bool | str]:
    """Run one scraper module with its flow run id."""
    name = scraper["name"]
    module = import_module(scraper["module"])
    config = get_config()

    try:
        staged = asyncio.run(module.run(config, run_id))
        if staged:
            logger.info("✅ %s staged", name)
        else:
            logger.info("⏭️ %s skipped (no changes)", name)
        return (name, bool(staged))
    except Exception as exc:
        logger.error("❌ %s failed: %s", name, exc)
        return (name, str(exc))


@task
def run_single_scraper(scraper: dict, run_id: str) -> tuple[str, bool | str]:
    """Run a single scraper and return (scraper_name, staged_bool_or_error)."""
    return _execute_scraper(scraper, run_id)


@flow(name="run_scraper")
def run_scraper(scraper_name: str) -> dict:
    """Run a single scraper by name."""
    preflight()
    run_id = init_run(domain="labels", technical_type="SCRAPER")

    try:
        config = get_config()
        scrapers = config.get("scrapers", [])
        scraper = next((s for s in scrapers if s["name"] == scraper_name), None)

        if not scraper:
            logger.error("Scraper '%s' not found in config", scraper_name)
            finalize_run(run_id=run_id, status="FAILED", number_files=0)
            return {"name": scraper_name, "success": False, "error": "Not found"}

        name, result = run_single_scraper(scraper, run_id)

        if isinstance(result, str):
            logger.error("❌ %s: %s", name, result)
            finalize_run(run_id=run_id, status="FAILED", number_files=0)
            return {"name": name, "success": False, "error": result}

        finalize_run(run_id=run_id, status="SUCCESS", number_files=1 if result else 0)
        return {"name": name, "success": True, "result": result}

    except Exception as exc:
        logger.exception("Flow failed: %s", exc)
        finalize_run(run_id=run_id, status="FAILED", number_files=0)
        raise


if __name__ == "__main__":
    import sys

    if len(sys.argv) != 2:
        raise SystemExit("Usage: python -m flows_staging.scrapers <scraper_name>")
    run_scraper(sys.argv[1])
