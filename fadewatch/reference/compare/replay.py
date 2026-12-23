"""Replay an incident's archive files with the reference implementation.

This path is independent of Kafka and Spark: the same archive files, read
directly, through the shared rules. Update files are read in parallel and
filtered to the watched prefixes; the changes are then applied in file order,
never sorted.
"""

import logging
from collections.abc import Iterator, Sequence
from concurrent.futures import ProcessPoolExecutor
from datetime import UTC, datetime
from functools import partial
from multiprocessing import get_context
from pathlib import Path

from pybgpkit_parser import Parser

from fadewatch.integrations.ris.service import RisArchiveService
from fadewatch.producers.replay.mrt import BgpkitReader
from fadewatch.producers.replay.schemas import Incident
from fadewatch.reference.rules import replay_by_minute, usable_observers
from fadewatch.reference.schemas import ChangeKind, RouteChange, RouteState

from .constants import UPDATE_BATCH_ROWS, UPDATE_FIELDS
from .errors import MissingInputError
from .schemas import ReferenceRun, Visibility

logger = logging.getLogger(__name__)

# (timestamp, kind, peer_ip, prefix) of a change to a watched prefix.
type WatchedChange = tuple[float, str, str, str]


def replay_incident(
    *, incident: Incident, data_dir: Path, workers: int
) -> ReferenceRun:
    snapshot_path, update_paths = _archive_paths(incident=incident, data_dir=data_dir)

    logger.info("Reading %s", snapshot_path.name)
    snapshot = BgpkitReader().read_snapshot(
        path=snapshot_path, watched_asns=frozenset(incident.watched_networks)
    )
    if not snapshot.table_sizes:
        raise MissingInputError(message=f"{snapshot_path} holds no IPv4 routes")
    observers = usable_observers(table_sizes=snapshot.table_sizes)
    state: RouteState = {prefix: set() for prefix in snapshot.watched_prefixes}
    for route in snapshot.routes:
        state[route.prefix].add(route.peer_ip)

    logger.info("Reading %d update files", len(update_paths))
    read = partial(read_watched_changes, watched=frozenset(state))
    context = get_context("forkserver")
    with ProcessPoolExecutor(max_workers=workers, mp_context=context) as executor:
        files = list(executor.map(read, update_paths))
    for path, (total, _) in zip(update_paths, files, strict=True):
        if total == 0:
            raise MissingInputError(message=f"{path} holds no route changes")

    def changes() -> Iterator[RouteChange]:
        for _, kept in files:
            for timestamp, kind, peer_ip, prefix in kept:
                yield RouteChange(
                    event_time=datetime.fromtimestamp(timestamp, UTC),
                    peer_ip=peer_ip,
                    prefix=prefix,
                    kind=ChangeKind(kind),
                )

    logger.info("Replaying")
    visibility: Visibility = {}
    minutes = []
    for row in replay_by_minute(
        state=state,
        changes=changes(),
        observers=observers,
        start=incident.snapshot,
        end=incident.end,
    ):
        minutes.append(row.minute)
        for prefix, value in row.visibility.items():
            visibility[(prefix, row.minute)] = value
    return ReferenceRun(
        minutes=minutes,
        table_sizes=snapshot.table_sizes,
        observers=observers,
        owners=snapshot.watched_prefixes,
        peer_asns={route.peer_ip: route.peer_asn for route in snapshot.routes},
        changes_read=sum(total for total, _ in files),
        visibility=visibility,
        final_state=state,
    )


# Executor.map calls it with the path as its only positional argument.
def read_watched_changes(
    path: Path, /, *, watched: frozenset[str]
) -> tuple[int, list[WatchedChange]]:
    """Count every change in an update file, and keep those to watched prefixes."""
    total = 0
    kept: list[WatchedChange] = []
    for batch in Parser(str(path)).iter_tuple_batches(UPDATE_FIELDS, UPDATE_BATCH_ROWS):
        total += len(batch)
        kept.extend(row for row in batch if row[3] in watched)
    return total, kept


def _archive_paths(*, incident: Incident, data_dir: Path) -> tuple[Path, list[Path]]:
    """The incident's snapshot and update files on disk. A missing or empty
    one stops the comparison; nothing is downloaded."""
    files = [
        RisArchiveService.snapshot_file(
            collector=incident.collector, at=incident.snapshot
        ),
        *RisArchiveService.update_files(
            collector=incident.collector, start=incident.snapshot, end=incident.end
        ),
    ]
    paths = [
        RisArchiveService.local_path(data_dir=data_dir, file=file) for file in files
    ]
    _check_present(paths=paths)
    return paths[0], paths[1:]


def _check_present(*, paths: Sequence[Path]) -> None:
    missing = [str(p) for p in paths if not p.is_file() or p.stat().st_size == 0]
    if missing:
        raise MissingInputError(
            message=f"{len(missing)} archive files missing or empty, first {missing[0]}"
        )
