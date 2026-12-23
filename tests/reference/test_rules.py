from datetime import UTC, datetime, timedelta

import pytest

from fadewatch.reference.rules import (
    apply_change,
    confirmed_losses,
    ip_version,
    replay_by_minute,
    usable_observers,
    usable_observers_by_version,
    visibility,
)
from fadewatch.reference.schemas import ChangeKind, IpVersion, RouteChange, RouteState

START = datetime(2021, 10, 4, 8, 0, tzinfo=UTC)
PREFIX = "129.134.30.0/24"
OTHER = "129.134.31.0/24"
A, B, C = "192.0.2.1", "192.0.2.2", "192.0.2.3"
V4, V6 = IpVersion.V4, IpVersion.V6
PREFIX6 = "2a03:2880:f0fc::/48"
A6, B6 = "2001:db8::1", "2001:db8::2"


def announce(*, peer: str, prefix: str = PREFIX, seconds: float = 0) -> RouteChange:
    return RouteChange(
        event_time=START + timedelta(seconds=seconds),
        peer_ip=peer,
        prefix=prefix,
        kind=ChangeKind.ANNOUNCE,
    )


def withdraw(*, peer: str, prefix: str = PREFIX, seconds: float = 0) -> RouteChange:
    return RouteChange(
        event_time=START + timedelta(seconds=seconds),
        peer_ip=peer,
        prefix=prefix,
        kind=ChangeKind.WITHDRAW,
    )


def run(*, changes: list[RouteChange], state: RouteState | None = None) -> RouteState:
    state = {} if state is None else state
    for change in changes:
        apply_change(state=state, change=change)
    return state


# apply_change ---------------------------------------------------------------


def test_announce_then_withdraw_leaves_no_route() -> None:
    state = run(changes=[announce(peer=A), withdraw(peer=A)])

    assert state[PREFIX] == set()


def test_withdrawing_a_route_never_announced_is_harmless() -> None:
    state = run(changes=[withdraw(peer=A)])

    assert state == {}


def test_announcing_twice_gives_one_route() -> None:
    state = run(changes=[announce(peer=A), announce(peer=A)])

    assert state[PREFIX] == {A}


def test_at_the_same_timestamp_the_later_change_in_order_wins() -> None:
    withdrawn = run(changes=[announce(peer=A), withdraw(peer=A)])
    announced = run(changes=[withdraw(peer=A), announce(peer=A)])

    assert withdrawn[PREFIX] == set()
    assert announced[PREFIX] == {A}


def test_the_same_input_in_the_same_order_gives_the_same_state() -> None:
    changes = [
        announce(peer=A),
        announce(peer=B),
        withdraw(peer=A, seconds=1),
        announce(peer=C, prefix=OTHER, seconds=2),
        withdraw(peer=B, seconds=2),
        announce(peer=A, seconds=2),
    ]

    assert run(changes=changes) == run(changes=changes) == {PREFIX: {A}, OTHER: {C}}


def test_a_route_from_another_origin_still_counts_as_a_route() -> None:
    # Changes carry no origin: an observer with any route to the prefix has one.
    state = run(changes=[announce(peer=A)], state={PREFIX: set()})

    assert state == {PREFIX: {A}}


def test_an_unknown_kind_is_refused() -> None:
    odd = RouteChange(event_time=START, peer_ip=A, prefix=PREFIX, kind="X")  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="unknown change kind"):
        apply_change(state={}, change=odd)


def test_kind_given_as_a_plain_string_works_like_spark_rows() -> None:
    row = RouteChange(event_time=START, peer_ip=A, prefix=PREFIX, kind="A")  # type: ignore[arg-type]

    assert run(changes=[row]) == {PREFIX: {A}}


# visibility -------------------------------------------------------------------


def test_visibility_is_the_share_of_usable_observers_with_a_route() -> None:
    state = {PREFIX: {A, B, "not usable"}, OTHER: set()}

    shares = visibility(state=state, observers={V4: frozenset({A, B, C, "spare"})})

    assert shares == {PREFIX: 0.5, OTHER: 0.0}


def test_visibility_needs_observers() -> None:
    with pytest.raises(ValueError, match="no usable IPv4 observers"):
        visibility(state={PREFIX: {A}}, observers={V4: frozenset()})


def test_each_prefix_counts_the_observers_of_its_own_family() -> None:
    state = {PREFIX: {A, A6}, PREFIX6: {A, A6}}
    observers = {V4: frozenset({A, B}), V6: frozenset({A6, B6, "2001:db8::3"})}

    shares = visibility(state=state, observers=observers)

    # A6 is no IPv4 observer, and A no IPv6 observer.
    assert shares == {PREFIX: 0.5, PREFIX6: pytest.approx(1 / 3)}


def test_an_ipv6_prefix_needs_ipv6_observers() -> None:
    with pytest.raises(ValueError, match=r"no usable IPv6 observers.*2a03:2880"):
        visibility(state={PREFIX6: {A6}}, observers={V4: frozenset({A})})


def test_the_family_comes_from_the_prefix() -> None:
    assert ip_version(prefix=PREFIX) == V4
    assert ip_version(prefix=PREFIX6) == V6


# usable_observers -------------------------------------------------------------


def test_usable_observers_hold_most_of_the_largest_table() -> None:
    sizes = {A: 1000, B: 750, C: 749}

    assert usable_observers(table_sizes=sizes) == frozenset({A, B})


def test_usable_observers_need_at_least_one_table() -> None:
    with pytest.raises(ValueError, match="no routes"):
        usable_observers(table_sizes={})


def test_usable_observers_are_chosen_per_family() -> None:
    sizes = {V4: {A: 1000, B: 700}, V6: {A6: 100, B6: 90}}

    assert usable_observers_by_version(table_sizes=sizes) == {
        V4: frozenset({A}),
        V6: frozenset({A6, B6}),
    }
    assert usable_observers_by_version(table_sizes={V4: {A: 1}, V6: {}})[V6] == (
        frozenset()
    )


# confirmed_losses -------------------------------------------------------------


@pytest.mark.parametrize(
    ("series", "expected"),
    [
        # A sharp drop that lasts: every low minute is part of the loss.
        ([1.0, 0.1, 0.0, 0.0, 0.0], [False, True, True, True, True]),
        # A 2-minute blip is not confirmed.
        ([1.0, 0.1, 0.1, 1.0, 1.0], [False, False, False, False, False]),
        # Exactly 3 minutes is confirmed, then it recovers.
        ([1.0, 0.1, 0.1, 0.1, 1.0], [False, True, True, True, False]),
        # 20% itself is not below the threshold.
        ([0.2, 0.2, 0.2, 0.2], [False, False, False, False]),
        # A loss running to the end of the series counts.
        ([1.0, 1.0, 0.0, 0.0, 0.0], [False, False, True, True, True]),
        ([], []),
    ],
    ids=["sharp drop", "blip", "three minutes", "at threshold", "to the end", "empty"],
)
def test_confirmed_losses(series: list[float], expected: list[bool]) -> None:
    assert confirmed_losses(series=series) == expected


# replay_by_minute -------------------------------------------------------------


def minutes(*, count: int) -> datetime:
    return START + timedelta(minutes=count)


def test_replay_applies_a_change_in_the_minute_before_its_time() -> None:
    state: RouteState = {PREFIX: {A}}
    changes = [
        withdraw(peer=A, seconds=59.999),  # still minute 08:00
        announce(peer=A, seconds=60),  # minute 08:01
    ]

    result = list(
        replay_by_minute(
            state=state,
            changes=changes,
            observers={V4: frozenset({A})},
            start=START,
            end=minutes(count=2),
        )
    )

    assert [(r.minute, r.visibility[PREFIX]) for r in result] == [
        (minutes(count=0), 0.0),
        (minutes(count=1), 1.0),
    ]


def test_replay_reports_every_minute_and_every_prefix() -> None:
    state: RouteState = {PREFIX: {A}, OTHER: set()}

    result = list(
        replay_by_minute(
            state=state,
            changes=[],
            observers={V4: frozenset({A, B})},
            start=START,
            end=minutes(count=3),
        )
    )

    assert [r.minute for r in result] == [minutes(count=i) for i in range(3)]
    assert all(r.visibility == {PREFIX: 0.5, OTHER: 0.0} for r in result)


def test_replay_skips_quiet_minutes_without_losing_them() -> None:
    state: RouteState = {PREFIX: set()}
    changes = [announce(peer=A, seconds=150)]  # 08:02:30

    result = list(
        replay_by_minute(
            state=state,
            changes=changes,
            observers={V4: frozenset({A})},
            start=START,
            end=minutes(count=4),
        )
    )

    assert [r.visibility[PREFIX] for r in result] == [0.0, 0.0, 1.0, 1.0]


def test_replay_never_reorders_changes() -> None:
    # The withdrawal carries the earlier time but comes later: it is applied
    # later, in the minute that is open when it arrives.
    state: RouteState = {PREFIX: {A}}
    changes = [announce(peer=B, seconds=70), withdraw(peer=A, seconds=30)]

    result = list(
        replay_by_minute(
            state=state,
            changes=changes,
            observers={V4: frozenset({A, B})},
            start=START,
            end=minutes(count=2),
        )
    )

    assert [r.visibility[PREFIX] for r in result] == [0.5, 0.5]
    assert state == {PREFIX: {B}}


def test_replay_stops_at_the_first_change_at_or_after_end() -> None:
    state: RouteState = {PREFIX: {A}}
    changes = [withdraw(peer=A, seconds=120), announce(peer=B, seconds=10)]

    result = list(
        replay_by_minute(
            state=state,
            changes=changes,
            observers={V4: frozenset({A, B})},
            start=START,
            end=minutes(count=2),
        )
    )

    assert [r.visibility[PREFIX] for r in result] == [0.5, 0.5]
    assert state == {PREFIX: {A}}  # neither change was applied


def test_replay_leaves_the_final_state_in_place() -> None:
    state: RouteState = {PREFIX: set()}

    for _ in replay_by_minute(
        state=state,
        changes=[announce(peer=A, seconds=5)],
        observers={V4: frozenset({A})},
        start=START,
        end=minutes(count=1),
    ):
        pass

    assert state == {PREFIX: {A}}


@pytest.mark.parametrize(
    ("start", "end", "message"),
    [
        (START, START, "before"),
        (START.replace(tzinfo=None), minutes(count=1), "timezone-aware"),
        (START + timedelta(seconds=30), minutes(count=2), "whole minute"),
    ],
)
def test_replay_checks_its_window(start: datetime, end: datetime, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        list(
            replay_by_minute(
                state={},
                changes=[],
                observers={V4: frozenset({A})},
                start=start,
                end=end,
            )
        )
