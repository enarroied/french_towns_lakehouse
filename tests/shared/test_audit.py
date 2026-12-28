"""Tests for flows_bronze.shared.audit module."""

from datetime import datetime
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from flows_bronze.shared.audit import _check_db
from flows_bronze.shared.audit import _check_internet_connection
from flows_bronze.shared.audit import _check_minio
from flows_bronze.shared.audit import _write_file_metadata
from flows_bronze.shared.audit import get_latest_hashes
from flows_bronze.shared.audit_db import _update_latest_run
from flows_bronze.shared.audit_db import _update_run_status
from flows_bronze.shared.models import FileMetadataRecord
from flows_bronze.shared.models import StageConfig


class TestGetLatestHashes:
    """Tests for get_latest_hashes function."""

    @pytest.mark.integration
    def test_returns_empty_dict_when_no_hashes(self):
        """Should return empty dict when no hashes exist."""
        pytest.skip("Requires Prefect API at http://127.0.0.1:4200")

        with patch("flows_bronze.shared.audit_db.get_latest_hashes", return_value={}):
            result = get_latest_hashes()

        assert result == {}


class TestWriteFileMetadata:
    """Tests for _write_file_metadata function."""

    def test_delegates_to_audit_db(self):
        """Should call audit_db.write_file_metadata with correct args."""
        config = MagicMock(spec=StageConfig)
        config.run_id = "test-run-id"
        record = FileMetadataRecord(
            name="test.csv",
            filename_timestamp="test_20240101.csv",
            source_url=None,
            size_mb=1.5,
            md5_hash="abc123",
            bucket="test-bucket",
            file_location="path/test.csv",
        )
        now = datetime.now()

        with patch("flows_bronze.shared.audit.audit_db.write_file_metadata") as mock_fn:
            _write_file_metadata(config, record, now)

        mock_fn.assert_called_once_with(config, record, now)


class TestUpdateLatestRun:
    """Tests for _update_latest_run function."""

    def test_marks_previous_runs_as_not_latest(self):
        """Should set is_latest=0 for previous runs and is_latest=1 for the new run."""
        mock_cursor = MagicMock()
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

        _update_latest_run(mock_conn, "new-run-id", "demographics")

        assert mock_cursor.execute.call_count == 2
        call_args_1 = mock_cursor.execute.call_args_list[0][0]
        call_args_2 = mock_cursor.execute.call_args_list[1][0]
        assert "UPDATE" in call_args_1[0]
        assert "demographics" in call_args_1[1]
        assert "new-run-id" in call_args_1[1]
        assert "UPDATE" in call_args_2[0]
        assert "new-run-id" in call_args_2[1]


class TestUpdateRunStatus:
    """Tests for _update_run_status function."""

    def test_updates_status_and_end_time(self):
        """Should update status, end_time, and number_files."""
        mock_cursor = MagicMock()
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        now = datetime.now()

        _update_run_status(
            mock_conn,
            run_id="test-run-id",
            status="SUCCESS",
            number_files=5,
            now=now,
        )

        mock_cursor.execute.assert_called_once()
        call_args = mock_cursor.execute.call_args[0]
        assert "UPDATE" in call_args[0]
        assert "status" in call_args[0]
        assert "end_time" in call_args[0]
        assert "number_files" in call_args[0]


class TestCheckDB:
    """Tests for _check_db function."""

    def test_calls_migrate(self):
        """Should call audit_db.migrate."""
        with (
            patch("flows_bronze.shared.audit.audit_db.migrate") as mock_migrate,
            patch("flows_bronze.shared.logging.get_run_logger") as mock_logger,
        ):
            mock_logger.return_value = MagicMock()
            _check_db()
            mock_migrate.assert_called_once()

    def test_raises_on_migrate_failure(self):
        """Should raise RuntimeError when migration fails."""
        with (
            patch(
                "flows_bronze.shared.audit.audit_db.migrate",
                side_effect=Exception("DB Error"),
            ),
            patch("flows_bronze.shared.logging.get_run_logger") as mock_logger,
        ):
            mock_logger.return_value = MagicMock()
            with pytest.raises(RuntimeError, match="Metadata DB not reachable"):
                _check_db()


class TestCheckMinIO:
    """Tests for _check_minio function."""

    def test_checks_minio_connection(self):
        """Should call MinIO list_buckets."""
        mock_client = MagicMock()
        with (
            patch(
                "flows_bronze.shared.minio.get_minio_client",
                return_value=mock_client,
            ),
            patch("flows_bronze.shared.logging.get_run_logger") as mock_logger,
        ):
            mock_logger.return_value = MagicMock()
            _check_minio()
            mock_client.list_buckets.assert_called_once()

    def test_raises_on_minio_failure(self):
        """Should raise RuntimeError when MinIO fails."""
        with (
            patch(
                "flows_bronze.shared.minio.get_minio_client",
                side_effect=Exception("Connection refused"),
            ),
            patch("flows_bronze.shared.logging.get_run_logger") as mock_logger,
        ):
            mock_logger.return_value = MagicMock()
            with pytest.raises(RuntimeError, match="MinIO not reachable"):
                _check_minio()


class TestCheckInternetConnection:
    """Tests for _check_internet_connection function."""

    def test_checks_internet_with_httpx(self):
        """Should use httpx to check internet connection."""
        with (
            patch("flows_bronze.shared.audit.httpx.head") as mock_head,
            patch("flows_bronze.shared.logging.get_run_logger") as mock_logger,
        ):
            mock_logger.return_value = MagicMock()
            _check_internet_connection()
            mock_head.assert_called_once_with("https://www.cloudflare.com", timeout=5)

    def test_raises_on_no_internet(self):
        """Should raise RuntimeError when no internet."""
        with (
            patch(
                "flows_bronze.shared.audit.httpx.head",
                side_effect=Exception("Network unreachable"),
            ),
            patch("flows_bronze.shared.logging.get_run_logger") as mock_logger,
        ):
            mock_logger.return_value = MagicMock()
            with pytest.raises(RuntimeError, match="No internet connection"):
                _check_internet_connection()
