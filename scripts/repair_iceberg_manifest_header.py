"""Repair a legacy Iceberg manifest whose Avro header content type is wrong.

The single historical ``dim_monument`` DELETE manifest written by an older
DuckDB release has ``content=data`` in its Avro header while its manifest-list
descriptor correctly declares a DELETE manifest. DuckDB 2.x validates these
fields and refuses to read the table.

This script rewrites only the Avro object-container header metadata:

* changes ``content`` from ``data`` to ``deletes``
* keeps the total file length identical (so the existing ``manifest_length``
  descriptor and all Iceberg snapshot references remain valid)
* leaves all manifest records and the sync marker untouched

It runs as a dry-run by default. Use ``--apply`` to upload the repaired object
after the backup has been verified.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import sys
from typing import BinaryIO

import boto3
from botocore.config import Config
from dotenv import find_dotenv
from dotenv import load_dotenv


DEFAULT_BUCKET = "lakehouse"
DEFAULT_KEY = (
    "lakehouse/dim_monument/metadata/d7aceb0a-3171-43b3-b606-d7347e8a1ef5-m0.avro"
)
OCF_MAGIC = b"Obj\x01"
SYNC_SIZE = 16


class ManifestRepairError(RuntimeError):
    """Raised when a manifest does not match the expected repair shape."""


def _read_long(stream: BinaryIO) -> int:
    """Read a zigzag-encoded Avro long from an object-container stream."""
    value = 0
    shift = 0
    while True:
        raw = stream.read(1)
        if not raw:
            raise ManifestRepairError("Unexpected end of Avro header")
        byte = raw[0]
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return (value >> 1) ^ -(value & 1)
        shift += 7
        if shift > 70:
            raise ManifestRepairError("Invalid Avro long encoding")


def _write_long(value: int) -> bytes:
    """Encode a non-negative integer as an Avro zigzag long."""
    if value < 0:
        raise ManifestRepairError("Only non-negative lengths are supported")
    unsigned = value << 1
    out = bytearray()
    while True:
        byte = unsigned & 0x7F
        unsigned >>= 7
        if unsigned:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def parse_header(
    data: bytes,
) -> tuple[list[tuple[str, bytes]], bytes, bytes, int]:
    """Split an Avro OCF file into header metadata, sync marker, body, header length."""
    if data[:4] != OCF_MAGIC:
        raise ManifestRepairError("Not an Avro object container file")
    stream = io.BytesIO(data)
    stream.read(4)
    entries: list[tuple[str, bytes]] = []
    count = _read_long(stream)
    while count != 0:
        if count < 0:
            count = -count
            _read_long(stream)  # block byte size
        for _ in range(count):
            key_len = _read_long(stream)
            key = stream.read(key_len).decode("utf-8")
            value_len = _read_long(stream)
            value = stream.read(value_len)
            entries.append((key, value))
        count = _read_long(stream)
    sync = stream.read(SYNC_SIZE)
    if len(sync) != SYNC_SIZE:
        raise ManifestRepairError("Incomplete Avro sync marker")
    body = data[stream.tell() :]
    return entries, sync, body, stream.tell()


def encode_header(entries: list[tuple[str, bytes]], sync: bytes) -> bytes:
    """Encode Avro OCF header metadata and sync marker."""
    if len(sync) != SYNC_SIZE:
        raise ManifestRepairError("Sync marker must be 16 bytes")
    out = bytearray(OCF_MAGIC)
    out += _write_long(len(entries))
    for key, value in entries:
        key_bytes = key.encode("utf-8")
        out += _write_long(len(key_bytes))
        out += key_bytes
        out += _write_long(len(value))
        out += value
    out += _write_long(0)
    out += sync
    return bytes(out)


def _normalize_type(schema: object) -> object:
    """Normalize primitive {"type": "x"} wrappers for equivalence checks."""
    if isinstance(schema, dict):
        if set(schema) == {"type"} and isinstance(schema["type"], str):
            return schema["type"]
        return {key: _normalize_type(val) for key, val in schema.items()}
    if isinstance(schema, list):
        return [_normalize_type(item) for item in schema]
    return schema


def _repair_avro_schema(value: bytes) -> bytes:
    """Shorten ``avro.schema`` by 3 bytes while preserving its semantics.

    ``content: data -> deletes`` grows the header by 3 bytes. We use the
    semantically equivalent primitive-type shorthand ``{"type":"int"} -> "int"``
    (saving 11 bytes), then add 8 bytes of insignificant JSON whitespace to keep
    the value length 3 bytes shorter than the original header value.
    """
    original_text = value.decode("utf-8")
    original_obj = json.loads(original_text)
    needle = '{"type":"int"}'
    if needle not in original_text:
        raise ManifestRepairError("Expected Avro primitive wrapper not found")

    replaced = original_text.replace(needle, '"int"', 1)
    target_len = len(value) - 3
    pad = target_len - len(replaced)
    if pad < 0 or not replaced.endswith("}"):
        raise ManifestRepairError("Cannot preserve manifest header length")
    replaced = replaced[:-1] + (" " * pad) + "}"
    if len(replaced) != target_len:
        raise ManifestRepairError("Avro schema padding length mismatch")

    new_obj = json.loads(replaced)
    if _normalize_type(original_obj) != _normalize_type(new_obj):
        raise ManifestRepairError("Avro schema changed semantically")
    return replaced.encode("utf-8")


def repair_manifest_bytes(data: bytes) -> bytes:
    """Return a repaired copy of the manifest with identical file size."""
    entries, sync, body, header_end = parse_header(data)
    metadata = dict(entries)
    if metadata.get("content") == b"deletes":
        return data
    if metadata.get("content") != b"data":
        raise ManifestRepairError(
            f"Unexpected manifest content metadata: {metadata.get('content')!r}"
        )
    if "avro.schema" not in metadata:
        raise ManifestRepairError("Required manifest header metadata is missing")

    new_entries: list[tuple[str, bytes]] = []
    for key, value in entries:
        if key == "content":
            new_value = b"deletes"
        elif key == "avro.schema":
            new_value = _repair_avro_schema(value)
        else:
            new_value = value
        new_entries.append((key, new_value))

    new_header = encode_header(new_entries, sync)
    if len(new_header) != header_end:
        raise ManifestRepairError(
            f"Header length changed: {header_end} -> {len(new_header)}"
        )
    repaired = new_header + body
    if len(repaired) != len(data):
        raise ManifestRepairError("Repaired manifest size changed")

    check_entries, check_sync, check_body, check_header_end = parse_header(repaired)
    if check_sync != sync or check_body != body or check_header_end != header_end:
        raise ManifestRepairError("Manifest payload changed during repair")
    if dict(check_entries).get("content") != b"deletes":
        raise ManifestRepairError("Repair did not set content=deletes")
    return repaired


def _s3_client():
    load_dotenv(find_dotenv())
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://localhost:19000"),
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", default=DEFAULT_BUCKET)
    parser.add_argument("--key", default=DEFAULT_KEY)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Upload the repaired manifest instead of only printing the result",
    )
    args = parser.parse_args()

    client = _s3_client()
    head = client.head_object(Bucket=args.bucket, Key=args.key)
    original = client.get_object(Bucket=args.bucket, Key=args.key)["Body"].read()
    entries, _, _, header_end = parse_header(original)
    current_content = dict(entries).get("content")
    if current_content == b"deletes":
        print(f"{args.key}: already repaired (content=deletes)")
        return
    if current_content != b"data":
        raise ManifestRepairError(f"Unexpected content metadata: {current_content!r}")

    repaired = repair_manifest_bytes(original)
    print(f"key: {args.key}")
    print(f"size: {len(original)} -> {len(repaired)} (unchanged)")
    print(f"header_end: {header_end}")
    print(f"original_sha256: {hashlib.sha256(original).hexdigest()}")
    print(f"repaired_sha256: {hashlib.sha256(repaired).hexdigest()}")

    if not args.apply:
        print("dry-run only; pass --apply to upload the repaired manifest")
        return

    client.put_object(
        Bucket=args.bucket,
        Key=args.key,
        Body=repaired,
        ContentType=head.get("ContentType", "application/octet-stream"),
        Metadata=head.get("Metadata", {}),
    )
    uploaded = client.get_object(Bucket=args.bucket, Key=args.key)["Body"].read()
    if uploaded != repaired:
        raise ManifestRepairError("Uploaded object does not match repaired bytes")
    print("applied: repaired manifest uploaded and verified")


if __name__ == "__main__":
    try:
        main()
    except (ManifestRepairError, KeyError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
