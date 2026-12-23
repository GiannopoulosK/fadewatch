from pathlib import Path

import pytest

from fadewatch.reference.compare.constants import ANSWER_KEY_NETWORKS
from fadewatch.watchlist.errors import WatchlistError
from fadewatch.watchlist.schemas import NetworkType
from fadewatch.watchlist.watchlist import load_watchlist

WATCHLIST = Path(__file__).resolve().parents[2] / "evaluation" / "watchlist.yaml"
ROGERS, OPTUS = 812, 4804

ENTRY = """
  - asn: {asn}
    name: Test
    organisation: Test
    country: {country}
    type: access
    reason: test
"""


def write(*, folder: Path, entries: list[tuple[int, str]]) -> Path:
    path = folder / "watchlist.yaml"
    networks = "".join(ENTRY.format(asn=asn, country=c) for asn, c in entries)
    path.write_text(f"frozen_on: 2026-12-23\nnetworks:{networks}", encoding="utf-8")
    return path


def test_the_frozen_watchlist_loads() -> None:
    watchlist = load_watchlist(path=WATCHLIST)

    assert len(watchlist.networks) == 54
    assert watchlist.changes == []
    assert watchlist.names[ROGERS] == "Rogers"
    assert watchlist.names[OPTUS] == "Optus"
    # The answer key's networks must stay watched.
    assert ANSWER_KEY_NETWORKS.issubset(watchlist.names)
    greek = [n for n in watchlist.networks if n.country == "GR"]
    assert len(greek) == 20
    assert {n.type for n in watchlist.networks} == set(NetworkType)


def test_a_network_is_listed_once(tmp_path: Path) -> None:
    path = write(folder=tmp_path, entries=[(1, "GR"), (2, "GR"), (1, "US")])

    with pytest.raises(WatchlistError, match=r"more than once: \[1\]"):
        load_watchlist(path=path)


def test_countries_are_two_letter_codes(tmp_path: Path) -> None:
    path = write(folder=tmp_path, entries=[(1, "Greece")])

    with pytest.raises(WatchlistError, match="country"):
        load_watchlist(path=path)


def test_a_missing_watchlist_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(WatchlistError, match="no watchlist file"):
        load_watchlist(path=tmp_path / "watchlist.yaml")
