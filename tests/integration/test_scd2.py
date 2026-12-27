"""Tests for flows_integration.shared.scd2 — column mapping and SCD2 merge logic."""

import duckdb
import pytest
from flows_integration.shared import scd2
from flows_integration.shared.scd2 import GEOMETRY_TYPES
from flows_integration.shared.scd2 import SCD_METADATA_COLS
from flows_integration.shared.scd2 import SCHEMA
from flows_integration.shared.scd2 import _map_columns
from flows_integration.shared.scd2 import _parquet_columns
from flows_integration.shared.scd2 import run_scd2_from_source


@pytest.fixture
def conn():
    c = duckdb.connect()
    yield c
    c.close()


# ---------------------------------------------------------------------------
# Column extraction
# ---------------------------------------------------------------------------


class TestParquetColumns:
    def test_returns_column_names_and_types(self, conn, monkeypatch):
        conn.execute("CREATE TABLE raw_test (id INTEGER, label VARCHAR)")
        monkeypatch.setattr(scd2, "source_relation_sql", lambda _: "raw_test")

        result = _parquet_columns(conn, "raw_test")

        assert ("id", "INTEGER") in result
        assert ("label", "VARCHAR") in result

    def test_strips_type_parameters(self, conn, monkeypatch):
        conn.execute("CREATE TABLE typed_test (val DECIMAL(10,2))")
        monkeypatch.setattr(scd2, "source_relation_sql", lambda _: "typed_test")

        result = _parquet_columns(conn, "typed_test")

        assert result == [("val", "DECIMAL")]

    def test_empty_table_returns_columns(self, conn, monkeypatch):
        conn.execute("CREATE TABLE empty_test (x INTEGER)")
        monkeypatch.setattr(scd2, "source_relation_sql", lambda _: "empty_test")

        result = _parquet_columns(conn, "empty_test")

        assert result == [("x", "INTEGER")]

    def test_parquet_columns_uses_s3_by_default(self):
        conn = duckdb.connect()
        with pytest.raises(duckdb.HTTPException, match="HTTP GET error"):
            _parquet_columns(conn, "nonexistent_table")
        conn.close()


# ---------------------------------------------------------------------------
# _map_columns
# ---------------------------------------------------------------------------


class TestMapColumns:
    def test_plain_columns(self):
        raw = [("name", "VARCHAR"), ("dept", "VARCHAR"), ("pop", "INTEGER")]
        plain, select_no_pref, select_pref, all_business, inc_hash, existing_hash = (
            _map_columns(raw)
        )
        assert plain == raw
        assert select_no_pref == ["name", "dept", "pop"]
        assert select_pref == ["inc.name", "inc.dept", "inc.pop"]
        assert all_business == ["name", "dept", "pop"]
        assert inc_hash == [
            "inc.name::VARCHAR",
            "inc.dept::VARCHAR",
            "inc.pop::VARCHAR",
        ]
        assert existing_hash == [
            "CAST(existing.name AS VARCHAR)",
            "CAST(existing.dept AS VARCHAR)",
            "CAST(existing.pop AS VARCHAR)",
        ]

    def test_geometry_columns_split_into_wkb_and_srid(self):
        raw = [("geom", "GEOMETRY"), ("name", "VARCHAR")]
        plain, select_no_pref, select_pref, all_business, inc_hash, existing_hash = (
            _map_columns(raw)
        )
        assert ("geom_wkb", "BINARY") in plain
        assert ("geom_srid", "INTEGER") in plain
        assert "ST_AsWKB(geom) AS geom_wkb" in select_no_pref
        assert "4326 AS geom_srid" in select_no_pref
        assert "ST_AsWKB(inc.geom) AS geom_wkb" in select_pref
        assert "4326 AS geom_srid" in select_pref
        assert "geom_wkb" in all_business
        assert "geom_srid" in all_business
        # Geometry hash uses ST_AsWKB, not geom_wkb directly
        assert any("ST_AsWKB" in h for h in inc_hash)
        assert any("geom_wkb" in h for h in existing_hash)

    def test_only_geometry(self):
        raw = [("geom", "GEOMETRY")]
        plain, *_ = _map_columns(raw)
        assert ("geom_wkb", "BINARY") in plain
        assert ("geom_srid", "INTEGER") in plain

    def test_empty_input(self):
        raw: list[tuple[str, str]] = []
        plain, select_no_pref, select_pref, all_business, inc_hash, existing_hash = (
            _map_columns(raw)
        )
        assert plain == []
        assert select_no_pref == []
        assert select_pref == []
        assert all_business == []
        assert inc_hash == []
        assert existing_hash == []

    def test_mixed_geometry_and_regular(self):
        raw = [("id", "INTEGER"), ("geom", "GEOMETRY"), ("label", "VARCHAR")]
        plain, select_no_pref, select_pref, all_business, inc_hash, existing_hash = (
            _map_columns(raw)
        )
        assert len(plain) == 4
        assert ("id", "INTEGER") in plain
        assert ("geom_wkb", "BINARY") in plain
        assert ("geom_srid", "INTEGER") in plain
        assert select_no_pref[0] == "id"
        assert select_pref[1] == "ST_AsWKB(inc.geom) AS geom_wkb"
        assert "geom_wkb" in all_business
        assert len(inc_hash) == 3
        assert len(existing_hash) == 3


# ---------------------------------------------------------------------------
# SCD2 merge logic — execute the real functions against local DuckDB tables
# ---------------------------------------------------------------------------


class TestConstants:
    def test_schema(self):
        assert SCHEMA == "lakehouse"

    def test_metadata_cols(self):
        assert "surrogate_key" in SCD_METADATA_COLS
        assert "effective_date" in SCD_METADATA_COLS
        assert "expiry_date" in SCD_METADATA_COLS
        assert "is_current" in SCD_METADATA_COLS
        assert "inserted_at" in SCD_METADATA_COLS
        assert len(SCD_METADATA_COLS) == 5

    def test_geometry_types(self):
        assert "GEOMETRY" in GEOMETRY_TYPES


class TestRunSCD2FromSource:
    """Execute the real SCD2 merge logic against a local DuckDB table."""

    FULL_NAME = "lakehouse.dim_test"
    RAW_COLUMNS = [("name", "VARCHAR"), ("dept", "VARCHAR")]
    NATURAL_KEY = ["name"]

    def _load_source(self, conn, rows: list[tuple[str, str]]) -> None:
        conn.execute("CREATE SCHEMA IF NOT EXISTS lakehouse")
        conn.execute("DROP TABLE IF EXISTS source_data")
        conn.execute("CREATE TABLE source_data (name VARCHAR, dept VARCHAR)")
        for name, dept in rows:
            conn.execute("INSERT INTO source_data VALUES (?, ?)", [name, dept])

    def _run(self, conn, rows: list[tuple[str, str]]) -> int:
        self._load_source(conn, rows)
        return run_scd2_from_source(
            conn,
            "source_data",
            self.FULL_NAME,
            self.RAW_COLUMNS,
            self.NATURAL_KEY,
        )

    def test_inserts_new_version_with_metadata(self, conn):
        inserted = self._run(conn, [("ville_x", "99")])

        assert inserted == 1
        row = conn.execute(
            "SELECT name, dept, is_current, CAST(expiry_date AS VARCHAR) "
            "FROM lakehouse.dim_test"
        ).fetchone()
        assert row == ("ville_x", "99", True, "9999-12-31")
        meta = conn.execute(
            "SELECT surrogate_key, effective_date, inserted_at FROM lakehouse.dim_test"
        ).fetchone()
        assert all(value is not None for value in meta)

    def test_unchanged_source_is_skipped(self, conn):
        assert self._run(conn, [("ville_x", "99")]) == 1
        original_key = conn.execute(
            "SELECT surrogate_key FROM lakehouse.dim_test"
        ).fetchone()[0]

        assert self._run(conn, [("ville_x", "99")]) == 0
        rows = conn.execute(
            "SELECT surrogate_key, is_current FROM lakehouse.dim_test"
        ).fetchall()
        assert rows == [(original_key, True)]

    def test_changed_value_expires_old_and_inserts_new(self, conn):
        assert self._run(conn, [("ville_x", "99")]) == 1
        assert self._run(conn, [("ville_x", "100")]) == 1

        rows = conn.execute(
            "SELECT dept, is_current, CAST(expiry_date AS VARCHAR) "
            "FROM lakehouse.dim_test ORDER BY dept"
        ).fetchall()
        assert rows == [
            ("100", True, "9999-12-31"),
            ("99", False, rows[1][2]),
        ]
        assert rows[1][2] != "9999-12-31"
        current_count = conn.execute(
            "SELECT COUNT(*) FROM lakehouse.dim_test WHERE is_current = true"
        ).fetchone()[0]
        assert current_count == 1

    def test_removed_natural_key_is_expired(self, conn):
        assert self._run(conn, [("ville_a", "10"), ("ville_b", "20")]) == 2
        assert self._run(conn, [("ville_a", "10")]) == 0

        rows = conn.execute(
            "SELECT name, is_current FROM lakehouse.dim_test ORDER BY name"
        ).fetchall()
        assert rows == [("ville_a", True), ("ville_b", False)]

    def test_empty_source_expires_all_current_rows(self, conn):
        assert self._run(conn, [("ville_a", "10")]) == 1
        assert self._run(conn, []) == 0
        current_count = conn.execute(
            "SELECT COUNT(*) FROM lakehouse.dim_test WHERE is_current = true"
        ).fetchone()[0]
        assert current_count == 0

    def test_multi_column_natural_key(self, conn):
        raw_columns = [
            ("name", "VARCHAR"),
            ("dept", "VARCHAR"),
            ("population", "VARCHAR"),
        ]
        natural_key = ["name", "dept"]
        conn.execute("CREATE SCHEMA IF NOT EXISTS lakehouse")
        conn.execute(
            "CREATE TABLE source_data (name VARCHAR, dept VARCHAR, population VARCHAR)"
        )
        conn.execute(
            "INSERT INTO source_data VALUES "
            "('ville_a', '01', '100'), ('ville_a', '02', '200')"
        )

        assert (
            run_scd2_from_source(
                conn, "source_data", self.FULL_NAME, raw_columns, natural_key
            )
            == 2
        )
        # Same natural keys with unchanged values insert nothing.
        assert (
            run_scd2_from_source(
                conn, "source_data", self.FULL_NAME, raw_columns, natural_key
            )
            == 0
        )

        conn.execute("DELETE FROM source_data")
        conn.execute(
            "INSERT INTO source_data VALUES "
            "('ville_a', '01', '100'), ('ville_a', '02', '201')"
        )
        assert (
            run_scd2_from_source(
                conn, "source_data", self.FULL_NAME, raw_columns, natural_key
            )
            == 1
        )

        rows = conn.execute(
            "SELECT name, dept, population, is_current "
            "FROM lakehouse.dim_test ORDER BY dept, is_current DESC"
        ).fetchall()
        assert rows == [
            ("ville_a", "01", "100", True),
            ("ville_a", "02", "201", True),
            ("ville_a", "02", "200", False),
        ]
