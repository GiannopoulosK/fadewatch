"""Encode and decode records with one Avro schema, framed so readers can tell
which schema wrote them."""

import json
from collections.abc import Mapping
from io import BytesIO
from pathlib import Path
from typing import Any

from fastavro import parse_schema, schemaless_reader, schemaless_writer
from fastavro.schema import fingerprint, to_parsing_canonical_form

from .constants import (
    FINGERPRINT_ALGORITHM,
    FINGERPRINT_BYTES,
    SINGLE_OBJECT_MARKER,
)
from .errors import CorruptMessageError, InvalidMessageError, UnknownSchemaError


class AvroCodec:
    """Avro single-object encoding for one schema.

    Every message starts with a 10-byte header: a 2-byte marker and the schema's
    fingerprint. decode refuses bytes with any other header instead of guessing,
    because Avro binary holds only values: read with the wrong schema, it can
    decode into plausible nonsense. Spark reads the same messages with
    from_avro(substring(value, 11), schema_json) after checking the header.

    encode is strict: every field must be present, no field may be extra, and
    values must match their types.
    """

    def __init__(self, *, schema_path: Path) -> None:
        if not schema_path.is_file():
            raise FileNotFoundError(f"Avro schema not found: {schema_path}")
        definition = json.loads(schema_path.read_text(encoding="utf-8"))
        self.schema_path = schema_path
        # The schema as one line of JSON, as Spark's from_avro wants it.
        self.schema_json = json.dumps(definition, separators=(",", ":"))
        self._schema = parse_schema(definition)
        canonical = to_parsing_canonical_form(self._schema)
        # fastavro's hex already lists the bytes in the little-endian order the
        # frame needs. Reading it as a number and writing it back little-endian
        # would reverse them, and Java's Avro would no longer recognise the
        # schema.
        self.fingerprint = bytes.fromhex(fingerprint(canonical, FINGERPRINT_ALGORITHM))
        if len(self.fingerprint) != FINGERPRINT_BYTES:
            raise ValueError(f"unexpected fingerprint length: {self.fingerprint.hex()}")
        self.header = SINGLE_OBJECT_MARKER + self.fingerprint

    def encode(self, *, record: Mapping[str, Any]) -> bytes:
        """Return the header followed by the record in Avro binary."""
        buffer = BytesIO()
        buffer.write(self.header)
        try:
            schemaless_writer(buffer, self._schema, dict(record), strict=True)
        except (ValueError, TypeError, OverflowError, KeyError) as error:
            raise InvalidMessageError(
                message=f"cannot encode with {self.schema_path.name}: {error}"
            )
        return buffer.getvalue()

    def decode(self, *, payload: bytes) -> dict[str, Any]:
        """Return the record, after checking the header and that nothing is left."""
        if not payload.startswith(self.header):
            raise UnknownSchemaError(
                message=(
                    f"header {payload[: len(self.header)].hex()} does not match "
                    f"{self.schema_path.name} ({self.header.hex()})"
                )
            )
        buffer = BytesIO(payload)
        buffer.seek(len(self.header))
        try:
            record = schemaless_reader(buffer, self._schema)
        except (EOFError, ValueError, TypeError, OverflowError, IndexError) as error:
            raise CorruptMessageError(
                message=f"cannot decode with {self.schema_path.name}: {error!r}"
            )
        if not isinstance(record, dict):
            raise TypeError(f"{self.schema_path.name} does not describe a record")
        left = len(payload) - buffer.tell()
        if left:
            raise CorruptMessageError(
                message=f"{left} bytes left after the record ({self.schema_path.name})"
            )
        return record
