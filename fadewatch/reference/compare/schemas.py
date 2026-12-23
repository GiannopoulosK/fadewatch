from datetime import datetime
from typing import NamedTuple

from fadewatch.reference.schemas import IpVersion, RouteState

# (prefix, minute) -> visibility.
type Visibility = dict[tuple[str, datetime], float]


class ReferenceRun(NamedTuple):
    """The reference implementation's replay of an incident's archive files."""

    minutes: list[datetime]
    # For each address family, peer IP -> routes in the snapshot. Observers
    # and owners cover only the families replayed.
    table_sizes: dict[IpVersion, dict[str, int]]
    observers: dict[IpVersion, frozenset[str]]
    # Watched prefix -> owning network, and peer IP -> its ASN.
    owners: dict[str, int]
    peer_asns: dict[str, int]
    # Every route change in the update files, watched or not.
    changes_read: int
    visibility: Visibility
    # The routes after the last change.
    final_state: RouteState


class Difference(NamedTuple):
    """A (prefix, minute) whose values differ, or which one side lacks."""

    minute: datetime
    prefix: str
    reference: float | None
    pipeline: float | None


class Check(NamedTuple):
    name: str
    expected: str
    got: str

    @property
    def passed(self) -> bool:
        return self.expected == self.got
