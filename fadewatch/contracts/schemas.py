"""Field types and enums shared by the message contracts."""

from enum import StrEnum
from typing import Annotated

from pydantic import Field

from .constants import MAX_ASN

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
