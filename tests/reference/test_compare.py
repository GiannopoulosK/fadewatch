from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from fadewatch.producers.replay.runs import load_incident
from fadewatch.reference.compare.compare import (
    answer_key,
    differences,
    first_drop,
    is_lost,
    is_normally_visible,
    largest_difference,
    minutes_between,
)
from fadewatch.reference.compare.constants import DNS_PREFIXES, FACEBOOK_ASN
from fadewatch.reference.compare.errors import MissingInputError
from fadewatch.reference.compare.replay import replay_incident
from fadewatch.reference.compare.schemas import Difference, ReferenceRun, Visibility
from fadewatch.reference.schemas import IpVersion

INCIDENTS = Path(__file__).resolve().parents[2] / "evaluation" / "incidents"
START = datetime(2021, 10, 4, 8, 0, tzinfo=UTC)
MINUTES = [START + timedelta(minutes=n) for n in range(540)]
M0, M1 = MINUTES[0], MINUTES[1]


def at(*, hour: int, minute: int) -> int:
    return (hour - 8) * 60 + minute


def test_equal_values_give_no_differences() -> None:
    values: Visibility = {("p", M0): 0.5, ("p", M1): 1.0}

    assert differences(reference=values, pipeline=dict(values)) == []


def test_largest_difference_covers_rows_both_sides_have() -> None:
    reference: Visibility = {("p", M0): 0.5, ("q", M0): 1.0}
    pipeline: Visibility = {("p", M0): 0.25, ("r", M0): 0.0}

    assert largest_difference(reference=reference, pipeline=pipeline) == 0.25
    assert largest_difference(reference={}, pipeline={}) == 0.0


def test_differences_within_the_tolerance_are_ignored() -> None:
    found = differences(
        reference={("p", M0): 0.5}, pipeline={("p", M0): 0.50005}, tolerance=0.0001
    )

    assert found == []


def test_differences_and_missing_rows_are_listed_earliest_first() -> None:
    reference: Visibility = {("p", M1): 0.5, ("q", M0): 1.0, ("r", M0): 0.25}
    pipeline: Visibility = {("p", M1): 0.75, ("r", M0): 0.25, ("s", M0): 1.0}

    assert differences(reference=reference, pipeline=pipeline) == [
        Difference(minute=M0, prefix="q", reference=1.0, pipeline=None),
        Difference(minute=M0, prefix="s", reference=None, pipeline=1.0),
        Difference(minute=M1, prefix="p", reference=0.5, pipeline=0.75),
    ]


def test_answer_key_terms() -> None:
    baseline = minutes_between(
        minutes=MINUTES, start=MINUTES[420].time(), end=MINUTES[450].time()
    )
    values = [1.0] * 540

    assert baseline == range(420, 450)
    assert is_normally_visible(values=values, baseline=baseline)
    assert not is_normally_visible(values=[0.79] * 540, baseline=baseline)
    assert not is_lost(values=values, after=450)
    # A loss of 3 minutes counts, and only if it reaches past the baseline.
    dipped = values[:460] + [0.1, 0.1, 0.1] + values[463:]
    assert is_lost(values=dipped, after=450)
    assert not is_lost(values=dipped, after=470)
    assert first_drop(values=dipped, minutes=MINUTES, window=range(455, 475)) == "15:40"
    assert first_drop(values=values, minutes=MINUTES, window=range(455, 475)) == "never"


def facebook_like() -> tuple[ReferenceRun, Visibility]:
    """Data shaped so that every line of the answer key holds."""
    observers = frozenset(f"10.0.0.{n}" for n in range(58))
    table_sizes = dict.fromkeys(observers, 900000) | {
        f"10.0.1.{n}": 1_000 for n in range(13)
    }
    ipv6_observers = frozenset(f"2001:db8::{n}" for n in range(40))
    holder = "10.0.0.7"
    drop = at(hour=15, minute=47)
    seen, gone, faint = [1.0] * 540, [0.0] * 540, [0.1] * 540
    lost = seen[:drop] + [1 / 58] * (540 - drop)
    # (prefixes, owner, visibility at every minute)
    groups: list[tuple[list[str], int, list[float]]] = [
        (list(DNS_PREFIXES), FACEBOOK_ASN, lost),
        ([f"31.13.{n}.0/24" for n in range(24)], FACEBOOK_ASN, lost),
        ([f"157.240.{n}.0/24" for n in range(93)], FACEBOOK_ASN, seen),
        ([f"69.171.{n}.0/24" for n in range(28)], FACEBOOK_ASN, faint),
        ([f"8.{n // 256}.{n % 256}.0/24" for n in range(2156)], 15169, seen),
        ([f"9.0.{n}.0/24" for n in range(190)], 13335, gone),
        # A network outside the answer key's five, normally visible and then
        # lost: the key must not count it.
        ([f"62.1.{n}.0/24" for n in range(10)], 3329, lost),
        # IPv6 prefixes are outside the answer key, which covers IPv4 only.
        ([f"2a03:2880:{n:x}::/48" for n in range(30)], FACEBOOK_ASN, gone),
    ]
    owners = {prefix: asn for prefixes, asn, _ in groups for prefix in prefixes}
    pipeline: Visibility = {
        (prefix, minute): value
        for prefixes, _, values in groups
        for prefix in prefixes
        for minute, value in zip(MINUTES, values, strict=True)
    }

    reference = ReferenceRun(
        minutes=MINUTES,
        table_sizes={
            IpVersion.V4: table_sizes,
            IpVersion.V6: dict.fromkeys(ipv6_observers, 100_000),
        },
        observers={IpVersion.V4: observers, IpVersion.V6: ipv6_observers},
        owners=owners,
        peer_asns={holder: 3320},
        changes_read=63_565_624,
        visibility=pipeline,
        final_state={prefix: {holder} for prefix in DNS_PREFIXES},
    )
    return reference, pipeline


def test_the_answer_key_passes_on_data_that_matches_it() -> None:
    reference, pipeline = facebook_like()

    checks = answer_key(reference=reference, pipeline=pipeline)

    assert [c for c in checks if not c.passed] == []
    assert len(checks) == 7


def test_the_answer_key_fails_when_one_more_prefix_is_lost() -> None:
    reference, pipeline = facebook_like()
    for minute in MINUTES[at(hour=16, minute=0) :]:
        pipeline[("157.240.0.0/24", minute)] = 0.0

    failed = {
        c.name: c.got
        for c in answer_key(reference=reference, pipeline=pipeline)
        if not c.passed
    }

    assert failed == {"Facebook prefixes lost": "27 of 119"}


def test_missing_archive_files_stop_the_comparison(tmp_path: Path) -> None:
    incident = load_incident(
        incidents_dir=INCIDENTS,
        name="facebook-2021",
        watchlist_file=INCIDENTS.parent / "watchlist.yaml",
    )

    with pytest.raises(MissingInputError, match="109 archive files missing"):
        replay_incident(
            incident=incident,
            data_dir=tmp_path,
            workers=1,
            ip_versions=frozenset({IpVersion.V4}),
        )
