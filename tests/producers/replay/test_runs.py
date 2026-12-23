import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError

from fadewatch.producers.replay.errors import (
    HeldOutIncidentError,
    IncidentNotFoundError,
    RunExistsError,
)
from fadewatch.producers.replay.runs import (
    create_run_dir,
    load_incident,
    next_run_id,
    write_metadata,
)
from fadewatch.producers.replay.schemas import (
    IncidentRole,
    RunMetadata,
    RunStatus,
)
from fadewatch.reference.schemas import IpVersion
from fadewatch.watchlist.errors import WatchlistError

EVALUATION = Path(__file__).resolve().parents[3] / "evaluation"
INCIDENTS = EVALUATION / "incidents"
WATCHLIST = EVALUATION / "watchlist.yaml"

INCIDENT_YAML = """
name: {name}
description: test
role: {role}
collector: rrc00
snapshot: "2021-10-04T08:00:00Z"
end: "{end}"
watched_networks:
  32934: Facebook
"""


def write_incident(
    *,
    folder: Path,
    name: str = "test-incident",
    role: str = "tuning",
    end: str = "2021-10-04T09:00:00Z",
    file_name: str | None = None,
) -> None:
    text = INCIDENT_YAML.format(name=name, role=role, end=end)
    (folder / f"{file_name or name}.yaml").write_text(text, encoding="utf-8")


def test_facebook_incident_loads() -> None:
    incident = load_incident(
        incidents_dir=INCIDENTS, name="facebook-2021", watchlist_file=WATCHLIST
    )

    assert incident.role == IncidentRole.TUNING
    assert incident.snapshot == datetime(2021, 10, 4, 8, 0, tzinfo=UTC)
    assert incident.end == datetime(2021, 10, 4, 17, 0, tzinfo=UTC)
    # It names no networks of its own, so it watches the whole watchlist.
    assert incident.watched_networks[32934] == "Meta"
    assert len(incident.watched_networks) == 54


def test_an_incident_may_name_its_own_networks(tmp_path: Path) -> None:
    write_incident(folder=tmp_path)

    incident = load_incident(
        incidents_dir=tmp_path,
        name="test-incident",
        watchlist_file=tmp_path / "missing.yaml",
    )

    assert incident.watched_networks == {32934: "Facebook"}


def test_an_incident_without_networks_needs_the_watchlist(tmp_path: Path) -> None:
    text = INCIDENT_YAML.format(
        name="test-incident", role="tuning", end="2021-10-04T09:00:00Z"
    ).split("watched_networks:")[0]
    (tmp_path / "test-incident.yaml").write_text(text, encoding="utf-8")

    with pytest.raises(WatchlistError, match="no watchlist file"):
        load_incident(
            incidents_dir=tmp_path,
            name="test-incident",
            watchlist_file=tmp_path / "missing.yaml",
        )


def test_missing_incident_lists_the_known_ones(tmp_path: Path) -> None:
    write_incident(folder=tmp_path, name="known")

    with pytest.raises(IncidentNotFoundError, match=r"\['known'\]"):
        load_incident(incidents_dir=tmp_path, name="unknown", watchlist_file=WATCHLIST)


def test_held_out_incidents_are_refused(tmp_path: Path) -> None:
    write_incident(folder=tmp_path, name="rogers-2022", role="held_out")

    with pytest.raises(HeldOutIncidentError, match="detector-v1-frozen"):
        load_incident(
            incidents_dir=tmp_path, name="rogers-2022", watchlist_file=WATCHLIST
        )


def test_file_must_name_itself(tmp_path: Path) -> None:
    write_incident(folder=tmp_path, name="other", file_name="mine")

    with pytest.raises(ValueError, match="names itself 'other'"):
        load_incident(incidents_dir=tmp_path, name="mine", watchlist_file=WATCHLIST)


def test_end_must_follow_the_snapshot(tmp_path: Path) -> None:
    write_incident(folder=tmp_path, end="2021-10-04T07:00:00Z")

    with pytest.raises(ValidationError, match="end must be after snapshot"):
        load_incident(
            incidents_dir=tmp_path, name="test-incident", watchlist_file=WATCHLIST
        )


def test_run_ids_count_up(tmp_path: Path) -> None:
    assert next_run_id(runs_dir=tmp_path / "missing", incident="fb") == "fb-r1"
    for name in ("fb-r1", "fb-r7", "fb-x-r9", "other-r20"):
        (tmp_path / name).mkdir()

    assert next_run_id(runs_dir=tmp_path, incident="fb") == "fb-r8"


def test_a_run_id_is_used_once(tmp_path: Path) -> None:
    create_run_dir(runs_dir=tmp_path / "runs", run_id="fb-r1")

    with pytest.raises(RunExistsError, match="fb-r1 already exists"):
        create_run_dir(runs_dir=tmp_path / "runs", run_id="fb-r1")


def test_metadata_is_written_as_json(tmp_path: Path) -> None:
    incident = load_incident(
        incidents_dir=INCIDENTS, name="facebook-2021", watchlist_file=WATCHLIST
    )
    metadata = RunMetadata(
        run_id="facebook-2021-r1",
        status=RunStatus.RUNNING,
        incident=incident,
        topic="bgp.raw.v1",
        started_at=datetime(2026, 12, 22, 15, 0, tzinfo=UTC),
        snapshot_file="bview.20211004.0800.gz",
        update_files=108,
        peers={IpVersion.V4: 2, IpVersion.V6: 1},
        observers={IpVersion.V4: ["10.0.0.1"], IpVersion.V6: ["2001:db8::1"]},
        watched_prefixes={"157.240.0.0/16": 32934},
    )

    write_metadata(run_dir=tmp_path, metadata=metadata)

    saved = json.loads((tmp_path / "metadata.json").read_text())
    assert saved["metadata_version"] == 3
    assert saved["partitions"] == 1
    assert saved["observers"] == {"4": ["10.0.0.1"], "6": ["2001:db8::1"]}
    assert metadata.ip_versions == {IpVersion.V4, IpVersion.V6}
    assert saved["status"] == "running"
    assert saved["incident"]["name"] == "facebook-2021"
    assert RunMetadata.model_validate(saved) == metadata
    assert not (tmp_path / "metadata.json.tmp").exists()

    # A version 1 file has no partition count (those runs used one partition)
    # and counts IPv4 only, in a plain number and list.
    del saved["partitions"]
    saved |= {"metadata_version": 1, "peers": 2, "observers": ["10.0.0.1"]}
    old = RunMetadata.model_validate(saved)
    assert old.partitions == 1
    assert old.peers == {IpVersion.V4: 2}
    assert old.observers == {IpVersion.V4: ["10.0.0.1"]}
    assert old.ip_versions == {IpVersion.V4}
