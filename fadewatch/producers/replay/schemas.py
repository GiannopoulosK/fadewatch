from datetime import datetime
from enum import StrEnum
from typing import Any, NamedTuple, Self

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from fadewatch.integrations.ris.constants import COLLECTOR_PATTERN
from fadewatch.reference.schemas import IpVersion

from .constants import METADATA_VERSION

# One parsed row: timestamp, kind, peer_ip, peer_asn, prefix, as_path,
# origin_asns (the order of MRT_FIELDS).
type Row = tuple[Any, ...]


class IncidentRole(StrEnum):
    # Results may guide tuning.
    TUNING = "tuning"
    # Replayed once, after the rules are frozen; never used for tuning.
    HELD_OUT = "held_out"


class Incident(BaseModel):
    """One incident to replay, read from evaluation/incidents/<name>.yaml."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(pattern=r"^[a-z0-9-]+$")
    description: str
    role: IncidentRole
    collector: str = Field(pattern=COLLECTOR_PATTERN)
    # The replay starts from the snapshot taken at this time...
    snapshot: AwareDatetime
    # ...and applies every update before this time.
    end: AwareDatetime
    # ASN -> name. Prefixes these networks originate in the snapshot are
    # watched. An incident file without it watches the whole watchlist.
    watched_networks: dict[int, str] = Field(min_length=1)

    @model_validator(mode="after")
    def _check_window(self) -> Self:
        if self.end <= self.snapshot:
            raise ValueError("end must be after snapshot")
        return self


class SnapshotRoute(NamedTuple):
    """A route to a watched prefix, as one observer held it in the snapshot."""

    peer_ip: str
    peer_asn: int
    prefix: str
    as_path: str
    origin_asns: tuple[int, ...]


class ParsedSnapshot(NamedTuple):
    # For each address family, peer IP -> number of routes it holds; decides
    # the usable observers of that family.
    table_sizes: dict[IpVersion, dict[str, int]]
    # Watched prefix -> the watched network that originates it.
    watched_prefixes: dict[str, int]
    routes: list[SnapshotRoute]


class ChangeGroup(NamedTuple):
    """Consecutive route changes with the same time, peer, kind and path."""

    timestamp: float
    kind: str  # "A" (announce) or "W" (withdraw)
    peer_ip: str
    peer_asn: int
    as_path: str | None
    origin_asns: tuple[int, ...]
    prefixes: tuple[str, ...]


class ParsedUpdates(NamedTuple):
    file_name: str
    # Route changes in the file: one per prefix announced or withdrawn.
    changes: int
    groups: list[ChangeGroup]


class MinuteEnd(NamedTuple):
    """Marker: every change before minute + 1 minute has been published."""

    minute: datetime


class RunStatus(StrEnum):
    # Still running, or stopped before the end: the run is incomplete.
    RUNNING = "running"
    COMPLETE = "complete"


class RunCounts(BaseModel):
    """Messages as the run produced them. Each MINUTE_END is one message here,
    although it goes to every partition of the topic."""

    snapshot_messages: int = 0
    update_messages: int = 0
    minute_end_messages: int = 0
    # Route changes in update messages: one per prefix announced or withdrawn.
    route_changes: int = 0

    @property
    def messages(self) -> int:
        return self.snapshot_messages + self.update_messages + self.minute_end_messages


class RunMetadata(BaseModel):
    """runs/<run_id>/metadata.json: what a run replayed, and how far it got."""

    metadata_version: int = METADATA_VERSION
    run_id: str
    status: RunStatus
    incident: Incident
    topic: str
    # Partitions of the topic. Every MINUTE_END marker goes to each of them,
    # so a consumer knows how many copies to wait for. Version 1 files lack
    # it: those runs all went to a one-partition topic.
    partitions: int = Field(default=1, ge=1)
    started_at: AwareDatetime
    finished_at: AwareDatetime | None = None
    snapshot_file: str
    update_files: int
    # For each address family: peers in the snapshot, and the ones with a
    # near-full table, which visibility counts. Version 1 and 2 files hold
    # IPv4 only, as a plain number and list.
    peers: dict[IpVersion, int]
    observers: dict[IpVersion, list[str]]
    # IPv4 and IPv6 prefixes, each with the network that owns it.
    watched_prefixes: dict[str, int]
    counts: RunCounts = Field(default_factory=RunCounts)
    # SHA-256 of every message in order, without run_id and ingest_time. Two
    # runs of the same incident must give the same value.
    content_sha256: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _read_ipv4_only_versions(cls, data: Any) -> Any:
        """Version 1 and 2 files counted IPv4 only, in a plain number and list."""
        if isinstance(data, dict) and isinstance(data.get("peers"), int):
            data = {
                **data,
                "peers": {IpVersion.V4: data["peers"]},
                "observers": {IpVersion.V4: data["observers"]},
            }
        return data

    @property
    def ip_versions(self) -> frozenset[IpVersion]:
        """The address families this run measured: those with observers."""
        return frozenset(v for v, observers in self.observers.items() if observers)
