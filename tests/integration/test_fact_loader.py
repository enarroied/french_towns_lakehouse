"""Tests for flows_integration.shared.fact_loader — constants and append logic."""

import duckdb
import pytest
from flows_integration.shared.fact_loader import SCHEMA
from flows_integration.shared.fact_loader import VALIDATED_BUCKET
from flows_integration.shared.fact_loader import append_new_rows
from flows_integration.shared.fact_loader import append_new_rows_from_source


class TestConstants:
    def test_schema(self):
        assert SCHEMA == "lakehouse"

    def test_validated_bucket(self):
        assert VALIDATED_BUCKET == "validated"


class TestAppendNewRowsFromSource:
    """Execute the real append-new-rows logic against a local DuckDB table."""

    FULL_NAME = "lakehouse.fact_test"
    NATURAL_KEY = ["commune_id"]

    @pytest.fixture
    def conn(self):
        c = duckdb.connect()
        yield c
        c.close()

    def _load_source(self, conn, rows: list[tuple[str, str]]) -> None:
        conn.execute("CREATE SCHEMA IF NOT EXISTS lakehouse")
        conn.execute("DROP TABLE IF EXISTS source_data")
        conn.execute(
            "CREATE TABLE source_data (commune_id VARCHAR, population VARCHAR)"
        )
        for commune_id, population in rows:
            conn.execute(
                "INSERT INTO source_data VALUES (?, ?)", [commune_id, population]
            )

    def _run(self, conn, rows: list[tuple[str, str]]) -> int:
        self._load_source(conn, rows)
        return append_new_rows_from_source(
            conn, "source_data", self.FULL_NAME, self.NATURAL_KEY
        )

    def test_appends_new_rows_and_sets_inserted_at(self, conn):
        inserted = self._run(conn, [("c01", "5000")])

        assert inserted == 1
        row = conn.execute(
            "SELECT commune_id, population, inserted_at FROM lakehouse.fact_test"
        ).fetchone()
        assert row[:2] == ("c01", "5000")
        assert row[2] is not None

    def test_skips_existing_natural_key(self, conn):
        assert self._run(conn, [("c01", "5000")]) == 1
        assert self._run(conn, [("c01", "6000")]) == 0

        rows = conn.execute(
            "SELECT commune_id, population FROM lakehouse.fact_test"
        ).fetchall()
        assert rows == [("c01", "5000")]

    def test_appends_only_unseen_rows(self, conn):
        assert self._run(conn, [("c01", "5000")]) == 1
        assert self._run(conn, [("c01", "5000"), ("c02", "3000")]) == 1
        total = conn.execute("SELECT COUNT(*) FROM lakehouse.fact_test").fetchone()[0]
        assert total == 2

    def test_empty_source_inserts_nothing(self, conn):
        assert self._run(conn, []) == 0
        total = conn.execute("SELECT COUNT(*) FROM lakehouse.fact_test").fetchone()[0]
        assert total == 0

    def test_multi_column_natural_key(self, conn):
        conn.execute("CREATE SCHEMA IF NOT EXISTS lakehouse")
        conn.execute(
            "CREATE TABLE source_data (key_a VARCHAR, key_b VARCHAR, val VARCHAR)"
        )
        conn.execute("INSERT INTO source_data VALUES ('a1', 'b1', '100')")

        inserted = append_new_rows_from_source(
            conn,
            "source_data",
            "lakehouse.fact_multi",
            ["key_a", "key_b"],
        )
        assert inserted == 1

        conn.execute("DELETE FROM source_data")
        conn.execute("INSERT INTO source_data VALUES ('a1', 'b1', '200')")
        assert (
            append_new_rows_from_source(
                conn,
                "source_data",
                "lakehouse.fact_multi",
                ["key_a", "key_b"],
            )
            == 0
        )
        rows = conn.execute(
            "SELECT key_a, key_b, val FROM lakehouse.fact_multi"
        ).fetchall()
        assert rows == [("a1", "b1", "100")]


class TestAppendNewRowsRequiresS3:
    """append_new_rows() reads from s3://validated/ — requires MinIO."""

    def test_raises_without_s3(self):
        conn = duckdb.connect()
        with pytest.raises(Exception, match="HTTP GET error|HTTP error"):
            append_new_rows(conn, "nonexistent_table", ["id"])
        conn.close()
