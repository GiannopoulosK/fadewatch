from collections.abc import Mapping
from datetime import datetime
from enum import IntEnum, StrEnum
from typing import NamedTuple


class IpVersion(IntEnum):
    """An address family. IPv4 and IPv6 routes come from separate sessions,
    often with different peer addresses, so each has its own observers."""

    V4 = 4
    V6 = 6


class ChangeKind(StrEnum):
    """What a route change does. The values are the ones MRT parsers use."""

    ANNOUNCE = "A"
    WITHDRAW = "W"


class RouteChange(NamedTuple):
    """One observer announcing or withdrawing a route to one prefix.

    A NamedTuple rather than a Pydantic model: a replay passes millions of these,
    and the Spark job hands over pandas rows, which are named tuples with the
    same field names, so both reach the same rules.
    """

    event_time: datetime
    peer_ip: str
    prefix: str
    kind: ChangeKind


class MinuteVisibility(NamedTuple):
    """The share of usable observers with a route to each prefix, at the end of
    one minute."""

    minute: datetime
    visibility: dict[str, float]


# For each watched prefix, the observers (by peer IP) that currently have a
# route to it. A prefix stays in the state with an empty set when every route
# is withdrawn, so it still gets a value for every minute.
type RouteState = dict[str, set[str]]

# The usable observers of each address family. A prefix's visibility counts
# only the observers of its own family.
type Observers = Mapping[IpVersion, frozenset[str]]
