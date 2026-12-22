"""Insert MINUTE_END markers into a stream of timed events."""

from collections.abc import Iterable, Iterator
from datetime import datetime

from fadewatch.reference.constants import ONE_MINUTE

from .errors import LateChangeError
from .schemas import MinuteEnd


def with_minute_markers[T](
    *, events: Iterable[tuple[datetime, T]], start: datetime, end: datetime
) -> Iterator[tuple[datetime, T] | MinuteEnd]:
    """Yield the events unchanged, with a MinuteEnd after the last event of
    each minute in [start, end).

    A minute closes when the first event of a later minute arrives, so empty
    minutes get a marker too, and the minutes left after the last event close
    at the end. Events at or after `end` pass through with no more markers.
    Raises LateChangeError if an event is older than a closed minute.
    """
    for name, moment in (("start", start), ("end", end)):
        if moment.tzinfo is None or moment.second or moment.microsecond:
            raise ValueError(f"{name} must be a timezone-aware whole minute")
    if start >= end:
        raise ValueError("start must be before end")
    open_minute = start
    for moment, event in events:
        if moment < open_minute:
            raise LateChangeError(
                message=f"change at {moment.isoformat()} arrived after minute "
                f"{(open_minute - ONE_MINUTE).isoformat()} was declared complete"
            )
        while open_minute < end and moment >= open_minute + ONE_MINUTE:
            yield MinuteEnd(minute=open_minute)
            open_minute += ONE_MINUTE
        yield moment, event
    while open_minute < end:
        yield MinuteEnd(minute=open_minute)
        open_minute += ONE_MINUTE
