import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from fadewatch.contracts.codec import AvroCodec
from fadewatch.contracts.constants import SINGLE_OBJECT_MARKER
from fadewatch.contracts.errors import (
    CorruptMessageError,
    InvalidMessageError,
    UnknownSchemaError,
)

SCHEMA: dict[str, Any] = {
    "type": "record",
    "name": "Point",
    "fields": [{"name": "x", "type": "long"}, {"name": "label", "type": "string"}],
}


def write_schema(*, folder: Path, schema: Mapping[str, Any]) -> Path:
    path = folder / "point.avsc"
    path.write_text(json.dumps(schema), encoding="utf-8")
    return path


@pytest.fixture
def codec(tmp_path: Path) -> AvroCodec:
    return AvroCodec(schema_path=write_schema(folder=tmp_path, schema=SCHEMA))


def test_round_trip(codec: AvroCodec) -> None:
    payload = codec.encode(record={"x": -5, "label": "a"})

    assert codec.decode(payload=payload) == {"x": -5, "label": "a"}


def test_header_is_marker_and_fingerprint(codec: AvroCodec) -> None:
    payload = codec.encode(record={"x": 1, "label": ""})

    assert codec.header == SINGLE_OBJECT_MARKER + codec.fingerprint
    assert len(codec.header) == 10
    assert payload.startswith(codec.header)


def test_fingerprint_ignores_formatting_and_docs(tmp_path: Path) -> None:
    # The fingerprint covers the parsing canonical form: names, types and order,
    # not whitespace or doc strings.
    documented = SCHEMA | {"doc": "A point."}
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    plain = AvroCodec(schema_path=write_schema(folder=tmp_path / "a", schema=SCHEMA))
    other = AvroCodec(
        schema_path=write_schema(folder=tmp_path / "b", schema=documented)
    )

    assert plain.fingerprint == other.fingerprint


def test_other_schema_is_refused(codec: AvroCodec, tmp_path: Path) -> None:
    reordered = SCHEMA | {"fields": list(reversed(SCHEMA["fields"]))}
    (tmp_path / "other").mkdir()
    other = AvroCodec(
        schema_path=write_schema(folder=tmp_path / "other", schema=reordered)
    )
    payload = other.encode(record={"x": 1, "label": "a"})

    with pytest.raises(UnknownSchemaError, match="does not match"):
        codec.decode(payload=payload)


@pytest.mark.parametrize("payload", [b"", b"\x00\x01", b"plain text, not avro"])
def test_unframed_bytes_are_refused(codec: AvroCodec, payload: bytes) -> None:
    with pytest.raises(UnknownSchemaError):
        codec.decode(payload=payload)


def test_truncated_message_is_refused(codec: AvroCodec) -> None:
    payload = codec.encode(record={"x": 1, "label": "a longer label"})

    with pytest.raises(CorruptMessageError):
        codec.decode(payload=payload[:-3])


def test_trailing_bytes_are_refused(codec: AvroCodec) -> None:
    payload = codec.encode(record={"x": 1, "label": "a"})

    with pytest.raises(CorruptMessageError, match="2 bytes left"):
        codec.decode(payload=payload + b"\x00\x00")


@pytest.mark.parametrize(
    ("record", "problem"),
    [
        ({"x": 1}, "missing"),
        ({"x": 1, "label": "a", "y": 2}, "more fields"),
        ({"x": "1", "label": "a"}, "x"),
        ({"x": 2**63, "label": "a"}, "too large"),
    ],
)
def test_invalid_records_are_refused(
    codec: AvroCodec, record: dict[str, object], problem: str
) -> None:
    with pytest.raises(InvalidMessageError, match=problem):
        codec.encode(record=record)


def test_missing_schema_file_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="Avro schema not found"):
        AvroCodec(schema_path=tmp_path / "missing.avsc")


def test_schema_json_is_one_line(codec: AvroCodec) -> None:
    assert "\n" not in codec.schema_json
    assert json.loads(codec.schema_json) == SCHEMA
