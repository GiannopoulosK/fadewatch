"""Incident files, run IDs and run metadata on disk."""

import re
from pathlib import Path

import yaml

from fadewatch.watchlist.watchlist import load_watchlist

from .constants import (
    INCIDENT_SUFFIX,
    METADATA_FILE,
    RUN_ID_FORMAT,
    RUN_ID_PATTERN,
)
from .errors import HeldOutIncidentError, IncidentNotFoundError, RunExistsError
from .schemas import Incident, IncidentRole, RunMetadata


def load_incident(*, incidents_dir: Path, name: str, watchlist_file: Path) -> Incident:
    """Read evaluation/incidents/<name>.yaml. Held-out incidents are refused.

    An incident that names no networks of its own watches the whole
    watchlist; the networks are copied into the incident, so a run's metadata
    records exactly what it watched.
    """
    path = incidents_dir / f"{name}{INCIDENT_SUFFIX}"
    if not path.is_file():
        known = sorted(p.stem for p in incidents_dir.glob(f"*{INCIDENT_SUFFIX}"))
        raise IncidentNotFoundError(
            message=f"no incident file {path}; known incidents: {known or 'none'}"
        )
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if isinstance(raw, dict) and "watched_networks" not in raw:
        raw["watched_networks"] = load_watchlist(path=watchlist_file).names
    incident = Incident.model_validate(raw)
    if incident.name != name:
        raise ValueError(f"{path} names itself {incident.name!r}, not {name!r}")
    if incident.role == IncidentRole.HELD_OUT:
        raise HeldOutIncidentError(
            message=f"{name} is held out: replay it only once, after the "
            "detection rules are frozen (tag detector-v1-frozen)"
        )
    return incident


def next_run_id(*, runs_dir: Path, incident: str) -> str:
    """<incident>-r<n>, one more than the highest number already used."""
    pattern = re.compile(RUN_ID_PATTERN.format(incident=re.escape(incident)))
    used = [
        int(match.group(1))
        for child in (runs_dir.iterdir() if runs_dir.is_dir() else ())
        if (match := pattern.match(child.name))
    ]
    return RUN_ID_FORMAT.format(incident=incident, number=max(used, default=0) + 1)


def create_run_dir(*, runs_dir: Path, run_id: str) -> Path:
    """Create runs/<run_id>/, refusing an ID that was used before."""
    runs_dir.mkdir(parents=True, exist_ok=True)
    run_dir = runs_dir / run_id
    try:
        run_dir.mkdir()
    except FileExistsError:
        raise RunExistsError(
            message=f"run {run_id} already exists in {runs_dir}; "
            "start a new run with a new ID instead of replaying into an old one"
        )
    return run_dir


def write_metadata(*, run_dir: Path, metadata: RunMetadata) -> None:
    """Replace metadata.json in one step, so it is never half-written."""
    target = run_dir / METADATA_FILE
    partial = target.with_name(target.name + ".tmp")
    partial.write_text(metadata.model_dump_json(indent=2) + "\n", encoding="utf-8")
    partial.replace(target)
