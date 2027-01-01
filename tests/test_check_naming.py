from __future__ import annotations

from pathlib import Path

from ci import check_naming


def _contract() -> tuple[dict, dict, list]:
    root = Path(__file__).parents[1]
    return check_naming.load_contract(root)


def _model(
    name: str,
    *,
    layer: str = "silver",
    meta: dict | None = None,
    columns: list[dict] | None = None,
) -> dict:
    return {
        "name": name,
        "_layer": layer,
        "meta": {"grain": ["id"]} if meta is None else meta,
        "columns": columns or [{"name": "id", "data_type": "VARCHAR"}],
    }


def _check(models: dict[str, dict], exceptions: list | None = None) -> list:
    object_patterns, column_patterns, default_exceptions = _contract()
    return check_naming.check_models(
        models,
        object_patterns,
        column_patterns,
        exceptions if exceptions is not None else default_exceptions,
    )


def test_valid_model_has_no_structural_violations():
    models = {
        "dim_example": _model(
            "dim_example",
            meta={"grain": ["id"], "scd_type": 2},
            columns=[
                {"name": "id", "data_type": "VARCHAR"},
                {"name": "example_entity_id", "data_type": "VARCHAR"},
                {"name": "valid_from", "data_type": "DATE"},
                {"name": "valid_to", "data_type": "DATE"},
                {"name": "is_current", "data_type": "BOOLEAN"},
                {"name": "inserted_at", "data_type": "TIMESTAMP"},
            ],
        )
    }
    rules = {v.rule for v in _check(models)}
    assert not rules & check_naming.STRUCTURAL_RULES


def test_bad_prefix_and_missing_grain_are_flagged():
    models = {
        "agg_orders": _model("agg_orders", meta={}, columns=[{"name": "id"}]),
    }
    rules = {v.rule for v in _check(models)}
    assert "object.prefix" in rules
    assert "metadata.grain" in rules


def test_fact_requires_required_dimensions_and_grain():
    models = {
        "fact_orders": _model(
            "fact_orders",
            meta={"grain": ["order_id"]},
            columns=[{"name": "order_id"}],
        )
    }
    rules = {v.rule for v in _check(models)}
    assert "metadata.required_dimensions" in rules


def test_banned_measure_and_boolean_prefix():
    models = {
        "fact_orders": _model(
            "fact_orders",
            meta={"grain": ["order_id"], "required_dimensions": ["order"]},
            columns=[
                {"name": "order_id"},
                {"name": "orders_nb", "data_type": "INTEGER"},
                {"name": "flag_active", "data_type": "BOOLEAN"},
                {"name": "is_active", "data_type": "INTEGER"},
            ],
        )
    }
    violations = _check(models)
    rules = {v.rule for v in violations}
    assert "column.banned_measure_synonym" in rules
    assert "column.boolean_prefix" in rules
    assert "column.boolean_type" in rules


def test_exception_suppresses_violation():
    models = {
        "fact_orders": _model(
            "fact_orders",
            meta={"grain": ["order_id"], "required_dimensions": ["order"]},
            columns=[{"name": "order_id"}, {"name": "nb_orders"}],
        )
    }
    exceptions = [
        {
            "rule": "column.banned_measure_synonym",
            "model": "fact_orders",
            "column": "nb_orders",
        }
    ]
    violations = _check(models, exceptions)
    assert not any(v.rule == "column.banned_measure_synonym" for v in violations)


def test_scd_dual_key_requires_version_and_entity_pair():
    scd_dim = _model(
        "dim_thing",
        meta={"grain": ["thing_entity_id", "valid_from"], "scd_type": 2},
        columns=[
            {"name": "id", "data_type": "VARCHAR"},
            {"name": "thing_entity_id", "data_type": "VARCHAR"},
            {"name": "valid_from", "data_type": "DATE"},
            {"name": "valid_to", "data_type": "DATE"},
            {"name": "is_current", "data_type": "BOOLEAN"},
            {"name": "inserted_at", "data_type": "TIMESTAMP"},
        ],
    )
    fact = _model(
        "fact_events",
        meta={"grain": ["thing_id"], "required_dimensions": ["thing"]},
        columns=[
            {
                "name": "thing_id",
                "data_type": "VARCHAR",
                "tests": [
                    {
                        "relationships": {
                            "arguments": {
                                "to": "ref('dim_thing')",
                                "field": "id",
                            }
                        }
                    }
                ],
            }
        ],
    )
    rules = {v.rule for v in _check({"dim_thing": scd_dim, "fact_events": fact})}
    assert "scd_reference.dual_key" in rules


def test_repo_project_has_no_structural_violations():
    violations = check_naming.check_project()
    structural = [v for v in violations if v.rule in check_naming.STRUCTURAL_RULES]
    assert structural == []
