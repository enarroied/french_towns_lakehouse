from __future__ import annotations

import pytest
from scripts.repair_iceberg_manifest_header import ManifestRepairError
from scripts.repair_iceberg_manifest_header import encode_header
from scripts.repair_iceberg_manifest_header import parse_header
from scripts.repair_iceberg_manifest_header import repair_manifest_bytes


SYNC = bytes(range(16))
BODY = b"\x04manifest-body"


def _sample_manifest(content: bytes = b"data") -> bytes:
    avro_schema = (
        b'{"type":"record","name":"manifest_entry",'
        b'"fields":[{"name":"status","type":{"type":"int"},"field-id":0}]}'
    )
    entries = [
        ("avro.codec", b"null"),
        ("avro.schema", avro_schema),
        ("partition-spec-id", b"0"),
        ("content", content),
        ("partition-spec", b"[]"),
        ("schema-id", b"0"),
        ("format-version", b"2"),
        ("schema", b'{"type":"struct","schema-id":0,"fields":[]}'),
    ]
    return encode_header(entries, SYNC) + BODY


def test_repair_preserves_file_length_and_body() -> None:
    original = _sample_manifest()
    repaired = repair_manifest_bytes(original)

    assert len(repaired) == len(original)
    entries, sync, body, header_end = parse_header(repaired)
    assert sync == SYNC
    assert body == BODY
    assert header_end == len(repaired) - len(BODY)
    assert dict(entries)["content"] == b"deletes"


def test_repair_is_idempotent() -> None:
    repaired = repair_manifest_bytes(_sample_manifest())
    assert repair_manifest_bytes(repaired) == repaired


def test_repair_rejects_unexpected_content() -> None:
    with pytest.raises(ManifestRepairError):
        repair_manifest_bytes(_sample_manifest(content=b"other"))


def test_parse_header_round_trip() -> None:
    original = _sample_manifest()
    entries, sync, body, _ = parse_header(original)
    assert sync == SYNC
    assert body == BODY
    assert dict(entries)["content"] == b"data"
