from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import pytest

from fadewatch.producers.replay.errors import LateChangeError
from fadewatch.producers.replay.schemas import MinuteEnd
from fadewatch.producers.replay.timeline import with_minute_markers

START = datetime(2021, 10, 4, 8, 0, tzinfo=UTC)


def at(*, minutes: int, seconds: int = 0) -> datetime:
    return START + timedelta(minutes=minutes, seconds=seconds)


def labels(*, items: Sequence[tuple[datetime, str] | MinuteEnd]) -> list[str]:
    return [
        f"END {item.minute:%H:%M}" if isinstance(item, MinuteEnd) else item[1]
        for item in items
    ]


def test_marker_follows_the_last_event_of_each_minute() -> None:
    events = [
        (at(minutes=0, seconds=5), "a"),
        (at(minutes=0, seconds=59), "b"),
        (at(minutes=1), "c"),
    ]

    items = list(with_minute_markers(events=events, start=START, end=at(minutes=2)))

    assert labels(items=items) == ["a", "b", "END 08:00", "c", "END 08:01"]


def test_empty_minutes_get_markers() -> None:
    events = [(at(minutes=3, seconds=1), "a")]

    items = list(with_minute_markers(events=events, start=START, end=at(minutes=5)))

    assert labels(items=items) == [
        "END 08:00",
        "END 08:01",
        "END 08:02",
        "a",
        "END 08:03",
        "END 08:04",
    ]


def test_no_events_still_close_every_minute() -> None:
    no_events: list[tuple[datetime, str]] = []

    items = list(with_minute_markers(events=no_events, start=START, end=at(minutes=2)))

    assert labels(items=items) == ["END 08:00", "END 08:01"]


def test_events_sharing_a_timestamp_keep_their_order() -> None:
    events = [(at(minutes=0), "w"), (at(minutes=0), "a")]

    items = list(with_minute_markers(events=events, start=START, end=at(minutes=1)))

    assert labels(items=items) == ["w", "a", "END 08:00"]


def test_events_at_or_after_the_end_pass_without_more_markers() -> None:
    events = [(at(minutes=0), "a"), (at(minutes=1), "late"), (at(minutes=7), "later")]

    items = list(with_minute_markers(events=events, start=START, end=at(minutes=1)))

    assert labels(items=items) == ["a", "END 08:00", "late", "later"]


def test_an_event_older_than_a_closed_minute_stops_the_replay() -> None:
    events = [(at(minutes=1), "a"), (at(minutes=0, seconds=30), "old")]

    with pytest.raises(LateChangeError, match="after minute 2021-10-04T08:00:00"):
        list(with_minute_markers(events=events, start=START, end=at(minutes=2)))


def test_an_older_event_inside_the_open_minute_is_fine() -> None:
    events = [(at(minutes=0, seconds=30), "a"), (at(minutes=0, seconds=10), "b")]

    items = list(with_minute_markers(events=events, start=START, end=at(minutes=1)))

    assert labels(items=items) == ["a", "b", "END 08:00"]


def test_an_event_before_the_start_is_late() -> None:
    with pytest.raises(LateChangeError):
        list(
            with_minute_markers(
                events=[(START - timedelta(seconds=1), "a")],
                start=START,
                end=at(minutes=1),
            )
        )


@pytest.mark.parametrize(
    ("start", "end"),
    [
        (START.replace(tzinfo=None), at(minutes=1)),
        (at(minutes=0, seconds=1), at(minutes=1)),
        (START, START),
    ],
    ids=["naive", "not-a-whole-minute", "empty-window"],
)
def test_window_must_be_whole_minutes(start: datetime, end: datetime) -> None:
    with pytest.raises(ValueError):
        list(with_minute_markers(events=[], start=start, end=end))
