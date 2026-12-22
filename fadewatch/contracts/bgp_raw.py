"""The bgp.raw.v1 contract as a class: one message, its rules, and its bytes.

contracts/bgp_raw_v1.avsc decides the bytes; BgpRawMessage decides what a valid
message is. Avro can check that each field has the right type, but not which
fields a message type fills, for example that a MINUTE_END names no peer. The
model checks both, whenever a message is built or decoded, so a producer bug
is caught before publishing and a bad message is caught on arrival.
"""

from enum import StrEnum
from functools import cache
from typing import Annotated, Self

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    model_validator,
)

from .codec import AvroCodec
from .constants import BGP_RAW_V1_FILE, MAX_ASN
from .errors import InvalidMessageError

# Strict: "41" is not quietly turned into 41, nor True into 1.
type Text = Annotated[str, Field(strict=True, min_length=1)]
type Asn = Annotated[int, Field(strict=True, ge=0, le=MAX_ASN)]
type Prefix = Annotated[str, Field(strict=True, min_length=1)]


class Source(StrEnum):
    RIS_LIVE = "RIS_LIVE"
    RIS_MRT = "RIS_MRT"


class MessageType(StrEnum):
    SNAPSHOT = "SNAPSHOT"
    UPDATE = "UPDATE"
    PEER_STATE = "PEER_STATE"
    MINUTE_END = "MINUTE_END"


class PeerState(StrEnum):
    UP = "UP"
    DOWN = "DOWN"


class BgpRawMessage(BaseModel):
    """One message on bgp.raw.v1. The fields and their order match the schema;
    every field must be given, None where the schema allows null.

    Building one with broken rules raises pydantic.ValidationError. decode
    raises a ContractError instead, so a consumer catches one kind of error for
    every unusable message.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: Text
    source: Source
    message_type: MessageType
    collector: Text
    peer_ip: Text | None
    peer_asn: Asn | None
    peer_state: PeerState | None
    # A naive time is refused: fastavro would read it as local time and shift
    # it without a word.
    event_time: AwareDatetime
    ingest_time: AwareDatetime
    sequence: Annotated[int, Field(strict=True, ge=0)]
    announcements: list[Prefix]
    withdrawals: list[Prefix]
    as_path: Text | None
    origin_asns: list[Asn]

    @model_validator(mode="after")
    def _check_rules(self) -> Self:
        problems = self.rule_violations()
        if problems:
            raise ValueError(
                f"{self.message_type} breaks bgp.raw.v1: " + "; ".join(problems)
            )
        return self

    def rule_violations(self) -> list[str]:
        """Every rule this message breaks, beyond the field types; empty if none."""
        problems = []
        if bool(self.announcements) != (self.as_path is not None):
            problems.append("as_path must be given exactly when prefixes are announced")
        if self.origin_asns and not self.announcements:
            problems.append("origin_asns must be empty when nothing is announced")
        match self.message_type:
            case MessageType.SNAPSHOT:
                problems += self._peer_violations() + self._snapshot_violations()
            case MessageType.UPDATE:
                problems += self._peer_violations() + self._update_violations()
            case MessageType.PEER_STATE:
                problems += self._peer_violations() + self._peer_state_violations()
            case MessageType.MINUTE_END:
                problems += self._minute_end_violations()
        return problems

    def encode(self) -> bytes:
        """The message as bytes for Kafka: header, then Avro binary."""
        return self._codec().encode(record=self.model_dump())

    @classmethod
    def decode(cls, *, payload: bytes) -> Self:
        """Read a message from Kafka bytes, or raise a ContractError saying why
        it is unusable."""
        record = cls._codec().decode(payload=payload)
        try:
            return cls.model_validate(record)
        except ValidationError as error:
            raise InvalidMessageError(message=str(error))

    @classmethod
    def avro_schema_json(cls) -> str:
        """The Avro schema as one line of JSON, for Spark's from_avro."""
        return cls._codec().schema_json

    @classmethod
    def avro_header(cls) -> bytes:
        """The 10 bytes every bgp.raw.v1 message starts with."""
        return cls._codec().header

    @staticmethod
    @cache
    def _codec() -> AvroCodec:
        # Read the schema once per process, on first use.
        return AvroCodec(schema_path=BGP_RAW_V1_FILE)

    def _peer_violations(self) -> list[str]:
        """Rules for every type that comes from a peer (all but MINUTE_END)."""
        problems = []
        if self.peer_ip is None or self.peer_asn is None:
            problems.append(
                f"{self.message_type} must name the peer (peer_ip and peer_asn)"
            )
        if self.message_type != MessageType.PEER_STATE and self.peer_state is not None:
            problems.append(f"{self.message_type} must not give peer_state")
        return problems

    def _snapshot_violations(self) -> list[str]:
        if not self.announcements or self.withdrawals:
            return ["SNAPSHOT must announce, and only announce, prefixes"]
        return []

    def _update_violations(self) -> list[str]:
        if not self.announcements and not self.withdrawals:
            return ["UPDATE must announce or withdraw at least one prefix"]
        return []

    def _peer_state_violations(self) -> list[str]:
        problems = []
        if self.peer_state is None:
            problems.append("PEER_STATE must give peer_state")
        if self.announcements or self.withdrawals:
            problems.append("PEER_STATE must not carry prefixes")
        return problems

    def _minute_end_violations(self) -> list[str]:
        problems = []
        if (self.peer_ip, self.peer_asn, self.peer_state) != (None, None, None):
            problems.append("MINUTE_END must not name a peer or a peer state")
        if self.announcements or self.withdrawals:
            problems.append("MINUTE_END must not carry prefixes")
        if self.event_time.second or self.event_time.microsecond:
            problems.append("MINUTE_END event_time must be a whole minute")
        return problems
