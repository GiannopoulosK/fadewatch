"""Compare pipeline output with the reference, and check the answer key.
Plain functions over plain data, so they are tested without Spark or files."""

import math
from collections.abc import Sequence
from datetime import datetime, time

from fadewatch.reference.constants import LOSS_THRESHOLD
from fadewatch.reference.rules import confirmed_losses, ip_version
from fadewatch.reference.schemas import IpVersion

from .constants import (
    ANSWER_KEY,
    ANSWER_KEY_NETWORKS,
    BASELINE,
    DNS_PREFIXES,
    DNS_WINDOW,
    FACEBOOK_ASN,
    NORMALLY_VISIBLE,
    TOLERANCE,
)
from .schemas import Check, Difference, ReferenceRun, Visibility


def differences(
    *, reference: Visibility, pipeline: Visibility, tolerance: float = TOLERANCE
) -> list[Difference]:
    """Every (prefix, minute) that one side lacks or where the values differ
    by more than the tolerance, earliest minute first."""
    found = [
        Difference(
            minute=minute,
            prefix=prefix,
            reference=reference.get((prefix, minute)),
            pipeline=pipeline.get((prefix, minute)),
        )
        for prefix, minute in reference.keys() | pipeline.keys()
    ]
    return sorted(
        (d for d in found if _differs(difference=d, tolerance=tolerance)),
        key=lambda d: (d.minute, d.prefix),
    )


def largest_difference(*, reference: Visibility, pipeline: Visibility) -> float:
    """The largest gap between the two sides over the rows both have."""
    return max(
        (
            abs(value - pipeline[key])
            for key, value in reference.items()
            if key in pipeline
        ),
        default=0.0,
    )


def _differs(*, difference: Difference, tolerance: float) -> bool:
    if difference.reference is None or difference.pipeline is None:
        return True
    return abs(difference.reference - difference.pipeline) > tolerance


def series(
    *, visibility: Visibility, prefix: str, minutes: Sequence[datetime]
) -> list[float]:
    """A prefix's visibility minute by minute; NaN where a minute is missing."""
    return [visibility.get((prefix, minute), math.nan) for minute in minutes]


def minutes_between(*, minutes: Sequence[datetime], start: time, end: time) -> range:
    """Indexes of the minutes from start (inclusive) to end (exclusive)."""
    times = [m.time() for m in minutes]
    return range(times.index(start), times.index(end))


def is_normally_visible(*, values: Sequence[float], baseline: range) -> bool:
    return sum(values[i] for i in baseline) / len(baseline) >= NORMALLY_VISIBLE


def is_lost(*, values: Sequence[float], after: int) -> bool:
    """A confirmed loss that includes a minute at or after index `after`."""
    return any(confirmed_losses(series=values)[after:])


def first_drop(
    *, values: Sequence[float], minutes: Sequence[datetime], window: range
) -> str:
    """The first minute in the window below the loss threshold, as HH:MM."""
    for index in window:
        if values[index] < LOSS_THRESHOLD:
            return f"{minutes[index]:%H:%M}"
    return "never"


def answer_key(*, reference: ReferenceRun, pipeline: Visibility) -> list[Check]:
    """The phase 0 answer key, checked on the pipeline's visibility.

    Counts read from the archive (observers, watched prefixes, route changes,
    which observer still holds a route) come from the reference replay of
    the same files; everything about visibility over time comes from the
    pipeline. Phase 0 looked at IPv4 only and at five networks, so the key
    covers the IPv4 prefixes of those five, however many the run watched.
    """
    v4_observers = reference.observers[IpVersion.V4]
    v4_owners = {
        prefix: asn
        for prefix, asn in reference.owners.items()
        if ip_version(prefix=prefix) == IpVersion.V4 and asn in ANSWER_KEY_NETWORKS
    }
    minutes = reference.minutes
    baseline = minutes_between(minutes=minutes, start=BASELINE[0], end=BASELINE[1])
    dns_window = minutes_between(
        minutes=minutes, start=DNS_WINDOW[0], end=DNS_WINDOW[1]
    )
    normal: dict[int, int] = {}
    lost: dict[int, int] = {}
    for prefix, asn in v4_owners.items():
        values = series(visibility=pipeline, prefix=prefix, minutes=minutes)
        if not is_normally_visible(values=values, baseline=baseline):
            continue
        normal[asn] = normal.get(asn, 0) + 1
        if is_lost(values=values, after=baseline.stop):
            lost[asn] = lost.get(asn, 0) + 1
    others = [asn for asn in normal if asn != FACEBOOK_ASN]

    drops = {
        first_drop(
            values=series(visibility=pipeline, prefix=prefix, minutes=minutes),
            minutes=minutes,
            window=dns_window,
        )
        for prefix in DNS_PREFIXES
    }
    last = minutes[-1]
    still_seen = {
        _observers_with_route(
            value=pipeline.get((prefix, last)), observers=len(v4_observers)
        )
        for prefix in DNS_PREFIXES
    }
    holders = sorted(
        {
            peer
            for prefix in DNS_PREFIXES
            for peer in reference.final_state[prefix] & v4_observers
        }
    )
    holder_asns = ", ".join(f"AS{reference.peer_asns[peer]}" for peer in holders)

    got = {
        "Usable observers": (
            f"{len(v4_observers)} of {len(reference.table_sizes[IpVersion.V4])}"
        ),
        "Watched prefixes in the snapshot": f"{len(v4_owners):,}",
        "Route changes read, 08:00 to 17:00 UTC": f"{reference.changes_read:,}",
        "Facebook prefixes lost": (
            f"{lost.get(FACEBOOK_ASN, 0)} of {normal.get(FACEBOOK_ASN, 0)}"
        ),
        "Prefixes lost by the other four networks": (
            f"{sum(lost.get(a, 0) for a in others)} "
            f"of {sum(normal[a] for a in others):,}"
        ),
        "DNS prefixes below 20%": " / ".join(f"{drop} UTC" for drop in sorted(drops)),
        "Observers still holding the DNS prefixes at 17:00": (
            " / ".join(sorted(still_seen)) + f" ({holder_asns})"
        ),
    }
    return [
        Check(name=name, expected=ANSWER_KEY[name], got=got[name])
        for name in ANSWER_KEY
    ]


def _observers_with_route(*, value: float | None, observers: int) -> str:
    """Visibility back to a count of observers; it is an exact share."""
    return "missing" if value is None else str(round(value * observers))
