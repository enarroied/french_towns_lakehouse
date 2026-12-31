"""Unit tests for the pure SQL transformations in migrate_scd_to_dbt."""

from __future__ import annotations

import hashlib
import importlib.util
import sys
from pathlib import Path

import duckdb
import pytest


REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def migration_mod():
    path = REPO_ROOT / "scripts" / "migrate_scd_to_dbt.py"
    spec = importlib.util.spec_from_file_location("migrate_scd_to_dbt", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _spec(migration_mod, name):
    return next(s for s in migration_mod.TABLE_SPECS if s.name == name)


def test_table_specs_cover_all_legacy_scd_dims(migration_mod):
    names = {spec.name for spec in migration_mod.TABLE_SPECS}
    assert names == {
        "dim_communes",
        "dim_geography",
        "dim_zip_codes",
        "dim_neighbour_communes",
        "dim_monument",
        "dim_criminality_indicateur",
    }
    assert all(
        len(spec.business_columns) == len(spec.business_exprs)
        for spec in migration_mod.TABLE_SPECS
    )


def test_projection_renames_commune_key_and_builds_deterministic_id(migration_mod):
    spec = _spec(migration_mod, "dim_communes")
    conn = duckdb.connect()
    try:
        conn.execute(
            """
            CREATE TABLE legacy (
                surrogate_key VARCHAR, effective_date DATE, expiry_date DATE,
                is_current BOOLEAN, inserted_at TIMESTAMPTZ,
                id VARCHAR, name VARCHAR, name_upper VARCHAR,
                arrondissement_code VARCHAR, arrondissement_name VARCHAR,
                department_code VARCHAR, department_name VARCHAR,
                region_code VARCHAR, region_name VARCHAR, territory_type VARCHAR,
                flag_corsica INTEGER, flag_metropole INTEGER, flag_prefecture INTEGER,
                flag_chef_lieu_arrondissement INTEGER, flag_sous_prefecture INTEGER
            )
            """
        )
        conn.execute(
            """
            INSERT INTO legacy VALUES
            ('old-uuid', DATE '2026-06-22', DATE '9999-12-31', TRUE,
             TIMESTAMPTZ '2026-06-22 00:00:00+00', '01001', 'Bourg', 'BOURG',
             NULL, NULL, '01', 'Ain', '84', 'Auvergne-Rhône-Alpes',
             'METROPOLE_DROM', 0, 1, 1, 1, 0)
            """
        )
        sql = migration_mod.build_migration_sql(spec, "legacy")
        row = conn.execute(sql).fetchone()
        columns = [d[0] for d in conn.execute(sql).description]
        result = dict(zip(columns, row, strict=True))
        expected_id = hashlib.md5(b"01001|2026-06-22").hexdigest()
        assert result["id"] == expected_id
        assert result["commune_entity_id"] == "01001"
        assert result["name"] == "Bourg"
        assert result["valid_from"].isoformat() == "2026-06-22"
        assert result["valid_to"].isoformat() == "9999-12-31"
        assert result["is_current"] is True
    finally:
        conn.close()


def test_projection_normalizes_same_day_version_and_keeps_history(migration_mod):
    spec = _spec(migration_mod, "dim_monument")
    conn = duckdb.connect()
    try:
        business = ", ".join(f"{c} VARCHAR" for c in spec.business_columns)
        conn.execute(
            f"""
            CREATE TABLE legacy (
                surrogate_key VARCHAR, effective_date DATE, expiry_date DATE,
                is_current BOOLEAN, inserted_at TIMESTAMPTZ,
                {business}
            )
            """
        )
        placeholders = ", ".join("?" for _ in spec.business_columns)
        old_values = ["PA00078302"] + [
            "old" if c == "name" else ("classé" if c == "protection_level" else None)
            for c in spec.business_columns[1:]
        ]
        new_values = ["PA00078302"] + [
            "new" if c == "name" else ("classé" if c == "protection_level" else None)
            for c in spec.business_columns[1:]
        ]
        conn.execute(
            f"""
            INSERT INTO legacy VALUES (?,?,?,?,?,{placeholders})
            """,
            [
                "old",
                "2026-06-24",
                "2026-06-24",
                False,
                "2026-06-24 22:25:26+00",
                *old_values,
            ],
        )
        conn.execute(
            f"""
            INSERT INTO legacy VALUES (?,?,?,?,?,{placeholders})
            """,
            [
                "new",
                "2026-06-24",
                "9999-12-31",
                True,
                "2026-06-24 22:52:25+00",
                *new_values,
            ],
        )
        sql = migration_mod.build_migration_sql(spec, "legacy")
        rows = conn.execute(sql).fetchall()
        columns_out = [d[0] for d in conn.execute(sql).description]
        results = [dict(zip(columns_out, r, strict=True)) for r in rows]
        expired = next(r for r in results if not r["is_current"])
        current = next(r for r in results if r["is_current"])
        assert expired["valid_from"].isoformat() == "2026-06-23"
        assert expired["valid_to"].isoformat() == "2026-06-24"
        assert current["valid_from"].isoformat() == "2026-06-24"
        assert current["valid_to"].isoformat() == "9999-12-31"
        assert expired["valid_to"] > expired["valid_from"]
        assert current["valid_to"] > current["valid_from"]
        # Distinct deterministic ids per version, same entity key.
        assert expired["id"] != current["id"]
        assert (
            expired["monument_entity_id"]
            == current["monument_entity_id"]
            == "PA00078302"
        )
        assert expired["name"] == "old" and current["name"] == "new"
    finally:
        conn.close()
