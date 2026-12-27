import logging
from importlib import import_module

from flows_staging.shared import get_config
from flows_staging.shared.audit import finalize_run
from flows_staging.shared.audit import init_run
from flows_staging.shared.audit import preflight
from prefect import flow
from prefect import task


logger = logging.getLogger(__name__)


def _execute_parser(parser: dict, run_id: str) -> tuple[str, bool | str]:
    """Run one custom parser module with its flow run id."""
    name = parser["name"]
    module = import_module(parser["module"])
    config = get_config()

    try:
        staged = module.run(config, run_id)
        if staged:
            logger.info("✅ %s staged", name)
        else:
            logger.info("⏭️ %s skipped (no changes)", name)
        return (name, bool(staged))
    except Exception as exc:
        logger.error("❌ %s failed: %s", name, exc)
        return (name, str(exc))


@task
def run_single_parser(parser: dict, run_id: str) -> tuple[str, bool | str]:
    """Run a single parser and return (parser_name, staged_bool_or_error)."""
    return _execute_parser(parser, run_id)


@flow(name="run_parser")
def run_parser(parser_name: str) -> dict:
    """Run a single custom parser by name."""
    preflight()
    run_id = init_run(domain="labels", technical_type="CUSTOM_PARSER")

    try:
        config = get_config()
        custom_parsers = config.get("custom_parsers", [])
        parser = next((p for p in custom_parsers if p["name"] == parser_name), None)

        if not parser:
            logger.error("Parser '%s' not found in config", parser_name)
            finalize_run(run_id=run_id, status="FAILED", number_files=0)
            return {"name": parser_name, "success": False, "error": "Not found"}

        name, result = run_single_parser(parser, run_id)

        if isinstance(result, str):
            logger.error("❌ %s failed: %s", name, result)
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
        raise SystemExit("Usage: python -m flows_staging.custom_parsers <parser_name>")
    run_parser(sys.argv[1])
