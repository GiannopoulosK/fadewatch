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


class VisibilityRow(NamedTuple):
    """One watched prefix at the end of one minute."""

    run_id: str
    collector: str
    prefix: str
    minute: datetime
    observers_with_route: int
    usable_observers: int
    visibility: float


@dataclass(kw_only=True)
class BucketState:
    """What one bucket remembers between micro-batches.

    routes holds, for each watched prefix in the bucket, the peers that have a
    route to it (the reference RouteState). last_sequence is the sequence
    number of the last message applied, so a message arriving out of order is
    caught instead of applied.
    """

    routes: RouteState = field(default_factory=dict)
    last_sequence: int = -1

    def to_json(self) -> str:
        """Saved as JSON with a version number, never pickle: a code change
        must not make an existing checkpoint unreadable."""
        return json.dumps(
            {
                "version": STATE_VERSION,
                "buckets": BUCKETS,
                "last_sequence": self.last_sequence,
                "routes": {
                    prefix: sorted(peers) for prefix, peers in self.routes.items()
                },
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
                    f"this code reads version {STATE_VERSION} with {BUCKETS} buckets"
                )
            )
        return cls(
            routes={prefix: set(peers) for prefix, peers in saved["routes"].items()},
            last_sequence=saved["last_sequence"],
        )
