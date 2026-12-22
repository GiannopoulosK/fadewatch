import json
import types
import typing
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest
from pydantic import ValidationError

from fadewatch.contracts.bgp_raw import BgpRawMessage
from fadewatch.contracts.constants import BGP_RAW_V1_FILE, MAX_ASN
from fadewatch.contracts.errors import InvalidMessageError, UnknownSchemaError
from fadewatch.contracts.schemas import MessageType, PeerState, Source

EVENT = datetime(2021, 10, 4, 15, 43, 7, 123456, tzinfo=UTC)
INGEST = datetime(2026, 12, 22, 14, 30, 0, 654321, tzinfo=UTC)
SCHEMA = json.loads(BGP_RAW_V1_FILE.read_text(encoding="utf-8"))


def peer_fields() -> dict[str, Any]:
    return {
        "run_id": "facebook-2021-10-04-r1",
        "source": Source.RIS_MRT,
        "collector": "rrc00",
        "peer_ip": "2001:7f8:1::a503:4232:1",
        "peer_asn": 4_200_000_000,
        "peer_state": None,
        "event_time": EVENT,
        "ingest_time": INGEST,
        "sequence": 41,
        "announcements": [],
        "withdrawals": [],
        "as_path": None,
        "origin_asns": [],
    }


def snapshot() -> dict[str, Any]:
    return peer_fields() | {
        "message_type": MessageType.SNAPSHOT,
        "peer_ip": "193.0.0.56",
        "peer_asn": 3333,
        "announcements": ["157.240.0.0/16", "2a03:2880::/32"],
        "as_path": "3333 1299 32934",
        "origin_asns": [32934],
    }


def update() -> dict[str, Any]:
    return peer_fields() | {
        "message_type": MessageType.UPDATE,
        "announcements": ["185.89.218.0/23"],
        "withdrawals": ["129.134.30.0/24", "129.134.31.0/24"],
        "as_path": "4200000000 6939 {64500,64501}",
        "origin_asns": [64500, 64501],
    }


def withdrawal() -> dict[str, Any]:
    return peer_fields() | {
        "message_type": MessageType.UPDATE,
        "withdrawals": ["129.134.30.0/24"],
    }


def peer_state() -> dict[str, Any]:
    return peer_fields() | {
        "message_type": MessageType.PEER_STATE,
        "peer_state": PeerState.DOWN,
    }


def minute_end() -> dict[str, Any]:
    return peer_fields() | {
        "message_type": MessageType.MINUTE_END,
        "peer_ip": None,
        "peer_asn": None,
        "event_time": datetime(2021, 10, 4, 15, 43, tzinfo=UTC),
        "sequence": 2**40,
    }


EXAMPLES = {
    "snapshot": snapshot,
    "update": update,
    "withdrawal": withdrawal,
    "peer_state": peer_state,
    "minute_end": minute_end,
}


@pytest.mark.parametrize("make", EXAMPLES.values(), ids=EXAMPLES.keys())
def test_every_message_type_round_trips_unchanged(make: Any) -> None:
    message = BgpRawMessage(**make())

    decoded = BgpRawMessage.decode(payload=message.encode())

    assert decoded == message
    assert decoded.model_dump() == make()
    assert decoded.event_time.tzinfo is not None


def test_examples_cover_every_message_type() -> None:
    covered = {make()["message_type"] for make in EXAMPLES.values()}
    assert covered == set(MessageType)


def test_times_in_another_zone_keep_their_instant() -> None:
    fields = update() | {"event_time": EVENT.astimezone(timezone(timedelta(hours=3)))}

    decoded = BgpRawMessage.decode(payload=BgpRawMessage(**fields).encode())

    assert decoded.event_time == EVENT
    assert decoded.event_time.utcoffset() == timedelta(0)


def test_fields_match_the_schema() -> None:
    # The class and the .avsc describe the same message: same names, same
    # order, and None allowed exactly where the schema allows null.
    schema_fields = {
        field["name"]: isinstance(field["type"], list) and "null" in field["type"]
        for field in SCHEMA["fields"]
    }
    model_fields = {
        name: _allows_none(annotation=info.annotation)
        for name, info in BgpRawMessage.model_fields.items()
    }

    assert list(model_fields) == list(schema_fields)
    assert model_fields == schema_fields


def _allows_none(*, annotation: Any) -> bool:
    if typing.get_origin(annotation) in (typing.Union, types.UnionType):
        return type(None) in typing.get_args(annotation)
    return False


def test_enums_match_the_schema() -> None:
    enums = {}
    for field in SCHEMA["fields"]:
        kinds = field["type"] if isinstance(field["type"], list) else [field["type"]]
        for kind in kinds:
            if isinstance(kind, dict) and kind["type"] == "enum":
                enums[kind["name"]] = kind["symbols"]

    assert enums == {
        "Source": [s.value for s in Source],
        "MessageType": [m.value for m in MessageType],
        "PeerState": [p.value for p in PeerState],
    }


def test_schema_is_frozen() -> None:
    # Messages framed with this fingerprint may already sit in Kafka and Delta.
    # If this fails, the schema changed: restore it, and put the change in a
    # new bgp_raw_v2.avsc with a new topic instead.
    # The value was checked against Java's Avro (parsingFingerprint64), so it
    # also guards the byte order of the fingerprint in the header.
    assert BgpRawMessage.avro_header().hex() == "c301" + "a210169b141f2cbd"


def test_avro_schema_json_is_the_file() -> None:
    assert json.loads(BgpRawMessage.avro_schema_json()) == SCHEMA


def test_messages_cannot_change() -> None:
    message = BgpRawMessage(**update())

    with pytest.raises(ValidationError, match="frozen"):
        message.sequence = 42  # type: ignore[misc]


@pytest.mark.parametrize(
    ("changes", "problem"),
    [
        ({"event_time": EVENT.replace(tzinfo=None)}, "timezone"),
        ({"peer_asn": MAX_ASN + 1}, "less than or equal"),
        ({"origin_asns": [-1]}, "greater than or equal"),
        ({"sequence": "41"}, "valid integer"),
        ({"peer_asn": True}, "valid integer"),
        ({"source": "RIS_RANDOM"}, "RIS_LIVE"),
        ({"extra": 1}, "Extra inputs"),
        ({"run_id": ""}, "at least 1 character"),
        ({"collector": ""}, "at least 1 character"),
        ({"sequence": -1}, "greater than or equal"),
    ],
)
def test_field_values_are_checked(changes: dict[str, Any], problem: str) -> None:
    # A naive time matters most: fastavro would read it as local time and
    # shift it silently.
    with pytest.raises(ValidationError, match=problem):
        BgpRawMessage(**(update() | changes))


def test_every_field_is_required() -> None:
    fields = update()
    del fields["peer_state"]

    with pytest.raises(ValidationError, match="peer_state"):
        BgpRawMessage(**fields)


def test_largest_asn_is_accepted() -> None:
    fields = update() | {"peer_asn": MAX_ASN, "origin_asns": [MAX_ASN]}

    decoded = BgpRawMessage.decode(payload=BgpRawMessage(**fields).encode())

    assert decoded.peer_asn == MAX_ASN


@pytest.mark.parametrize(
    ("make", "changes", "problem"),
    [
        (minute_end, {"peer_ip": "193.0.0.56"}, "must not name a peer"),
        (minute_end, {"peer_state": PeerState.UP}, "must not name a peer"),
        (minute_end, {"withdrawals": ["10.0.0.0/8"]}, "must not carry prefixes"),
        (
            minute_end,
            {"event_time": datetime(2021, 10, 4, 15, 43, 1, tzinfo=UTC)},
            "whole minute",
        ),
        (update, {"peer_asn": None}, "must name the peer"),
        (update, {"peer_state": PeerState.UP}, "must not give peer_state"),
        (withdrawal, {"withdrawals": []}, "at least one prefix"),
        (withdrawal, {"as_path": "3333 32934"}, "as_path must be given exactly"),
        (withdrawal, {"origin_asns": [32934]}, "origin_asns must be empty"),
        (update, {"as_path": None}, "as_path must be given exactly"),
        (snapshot, {"withdrawals": ["10.0.0.0/8"]}, "only announce"),
        (peer_state, {"peer_state": None}, "must give peer_state"),
        (peer_state, {"withdrawals": ["10.0.0.0/8"]}, "must not carry prefixes"),
    ],
)
def test_rules_for_each_message_type(
    make: Any, changes: dict[str, Any], problem: str
) -> None:
    with pytest.raises(ValidationError, match=problem):
        BgpRawMessage(**(make() | changes))


@pytest.mark.parametrize("make", EXAMPLES.values(), ids=EXAMPLES.keys())
def test_examples_break_no_rule(make: Any) -> None:
    assert BgpRawMessage(**make()).rule_violations() == []


def test_decode_applies_the_rules_too() -> None:
    # Written by a producer that skipped the class: valid Avro, invalid message.
    broken = minute_end() | {"peer_ip": "193.0.0.56", "peer_asn": 3333}
    payload = BgpRawMessage._codec().encode(record=broken)

    with pytest.raises(InvalidMessageError, match="must not name a peer"):
        BgpRawMessage.decode(payload=payload)


def test_decode_refuses_other_bytes() -> None:
    with pytest.raises(UnknownSchemaError):
        BgpRawMessage.decode(payload=b"not a bgp.raw.v1 message")
