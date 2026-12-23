import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, NamedTuple

from fadewatch.reference.schemas import RouteState

from .constants import BUCKETS, STATE_VERSION
from .errors import StateLayoutError


class BucketRow(NamedTuple):
    """One row for the bucket function: a change to one prefix, or a copy of a
    MINUTE_END marker (prefix, peer_ip and kind are then null)."""

    message_type: str
    sequence: int
    event_time: datetime
    peer_ip: str | None
    prefix: str | None
    # "A" or "W", as in fadewatch.reference.schemas.ChangeKind.
    kind: str | None
    # The Kafka partition the message was read from.
    kafka_partition: int


class VisibilityRow(NamedTuple):
    """One watched prefix at the end of one minute."""

    run_id: str
    collector: str
    prefix: str
    ip_version: int
    minute: datetime
    observers_with_route: int
    usable_observers: int
    visibility: float


@dataclass(kw_only=True)
class BucketState:
    """What one bucket remembers between micro-batches.

    routes holds, for each watched prefix in the bucket, the peers that have a
    route to it (the reference RouteState). Kafka keeps order only within a
    partition, so the rest is kept per partition:

    - last_sequence: the sequence number last read from each partition. A
      smaller one later means the partition's order was broken.
    - last_marker: the sequence number of the last MINUTE_END marker read
      from each partition.
    - waiting: rows read but not applied yet, because some partition has not
      delivered a marker after them. Rows apply in sequence order once every
      partition has.
    - applied_through: every row up to this sequence number is applied.
    """

    routes: RouteState = field(default_factory=dict)
    last_sequence: dict[int, int] = field(default_factory=dict)
    last_marker: dict[int, int] = field(default_factory=dict)
    waiting: list[BucketRow] = field(default_factory=list)
    applied_through: int = -1

    def to_json(self) -> str:
        """Saved as JSON with a version number, never pickle: a code change
        must not make an existing checkpoint unreadable."""
        return json.dumps(
            {
                "version": STATE_VERSION,
                "buckets": BUCKETS,
                "routes": {
                    prefix: sorted(peers) for prefix, peers in self.routes.items()
                },
                # JSON object keys are text: partitions are written as "0", "1"...
                "last_sequence": self.last_sequence,
                "last_marker": self.last_marker,
                "waiting": [
                    [*row[:2], row.event_time.isoformat(), *row[3:]]
                    for row in self.waiting
                ],
                "applied_through": self.applied_through,
            },
            separators=(",", ":"),
        )

    @classmethod
    def from_json(cls, *, data: str) -> "BucketState":
        saved: dict[str, Any] = json.loads(data)
        layout = (saved.get("version"), saved.get("buckets"))
        if layout != (STATE_VERSION, BUCKETS):
            raise StateLayoutError(
                message=(
                    f"saved state has version {layout[0]} and {layout[1]} buckets; "
                    f"this code reads version {STATE_VERSION} with {BUCKETS} "
                    "buckets. Start a new checkpoint; the tables can stay."
                )
            )
        return cls(
            routes={prefix: set(peers) for prefix, peers in saved["routes"].items()},
            last_sequence=_by_partition(saved=saved["last_sequence"]),
            last_marker=_by_partition(saved=saved["last_marker"]),
            waiting=[
                BucketRow(
                    message_type=row[0],
                    sequence=row[1],
                    event_time=datetime.fromisoformat(row[2]),
                    peer_ip=row[3],
                    prefix=row[4],
                    kind=row[5],
                    kafka_partition=row[6],
                )
                for row in saved["waiting"]
            ],
            applied_through=saved["applied_through"],
        )


def _by_partition(*, saved: dict[str, int]) -> dict[int, int]:
    return {int(partition): sequence for partition, sequence in saved.items()}
