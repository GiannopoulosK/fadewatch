from collections.abc import Iterable, Iterator, Mapping, Sequence
from datetime import datetime

from .constants import CONFIRM_MINUTES, FULL_TABLE_SHARE, LOSS_THRESHOLD, ONE_MINUTE
from .schemas import ChangeKind, MinuteVisibility, RouteChange, RouteState


def apply_change(*, state: RouteState, change: RouteChange) -> None:
    """Apply one change to the state, in place.

    An announcement gives the observer a route, whichever network it names as
    the origin: the question is only whether the observer can reach the prefix.
    A withdrawal takes the route away. Withdrawing a route that was never
    announced does nothing, and does not add the prefix to the state.
    """
    if change.kind == ChangeKind.ANNOUNCE:
        state.setdefault(change.prefix, set()).add(change.peer_ip)
    elif change.kind == ChangeKind.WITHDRAW:
        peers = state.get(change.prefix)
        if peers is not None:
            peers.discard(change.peer_ip)
    else:
        raise ValueError(f"unknown change kind: {change.kind!r}")


def visibility(*, state: RouteState, observers: frozenset[str]) -> dict[str, float]:
    """For each prefix in the state, the share of usable observers with a route.

    Routes held by observers outside the usable set are ignored, so the state can
    hold every peer and the choice of observers can change without a replay.
    """
    if not observers:
        raise ValueError("no usable observers: visibility is undefined")
    total = len(observers)
    return {prefix: len(peers & observers) / total for prefix, peers in state.items()}


def usable_observers(
    *, table_sizes: Mapping[str, int], share: float = FULL_TABLE_SHARE
) -> frozenset[str]:
    """Observers whose table holds at least `share` of the largest table.

    table_sizes maps each peer IP to the number of IPv4 routes it has in the
    snapshot.
    """
    if not table_sizes:
        raise ValueError("the snapshot has no routes, so no observer is usable")
    needed = share * max(table_sizes.values())
    return frozenset(peer for peer, size in table_sizes.items() if size >= needed)


def confirmed_losses(
    *,
    series: Sequence[float],
    threshold: float = LOSS_THRESHOLD,
    minutes: int = CONFIRM_MINUTES,
) -> list[bool]:
    """For each minute, whether it belongs to a loss: a run of at least `minutes`
    consecutive minutes with visibility below `threshold`. Shorter dips are
    ignored, so a brief blip is not reported."""
    result = [False] * len(series)
    run = 0
    # A final value of 1.0 closes a loss that runs to the end of the series.
    for index, value in enumerate([*series, 1.0]):
        if value < threshold:
            run += 1
            continue
        if run >= minutes:
            result[index - run : index] = [True] * run
        run = 0
    return result


def replay_by_minute(
    *,
    state: RouteState,
    changes: Iterable[RouteChange],
    observers: frozenset[str],
    start: datetime,
    end: datetime,
) -> Iterator[MinuteVisibility]:
    """Apply changes in the order given, and yield the visibility of every minute
    from start up to end.

    The value for minute M is the state after every change with an event time
    before M + 1 minute, so the 15:43 row shows the state at 15:44:00.

    Changes are never reordered: they must arrive in their original order, since
    two changes can share a timestamp. One that arrives after a later minute has
    been closed is applied in the minute open at the time. The replay ends at the
    first change at or after `end`, which is not applied.

    state is updated in place, so afterwards it holds the final state.
    """
    for name, moment in (("start", start), ("end", end)):
        if moment.utcoffset() is None:
            raise ValueError(f"{name} must be timezone-aware")
        if moment.second or moment.microsecond:
            raise ValueError(f"{name} must be a whole minute, got {moment.isoformat()}")
    if start >= end:
        raise ValueError(
            f"start {start.isoformat()} is not before end {end.isoformat()}"
        )

    minute = start
    for change in changes:
        while minute < end and change.event_time >= minute + ONE_MINUTE:
            yield MinuteVisibility(
                minute=minute, visibility=visibility(state=state, observers=observers)
            )
            minute += ONE_MINUTE
        if minute >= end:
            return
        apply_change(state=state, change=change)
    while minute < end:
        yield MinuteVisibility(
            minute=minute, visibility=visibility(state=state, observers=observers)
        )
        minute += ONE_MINUTE
