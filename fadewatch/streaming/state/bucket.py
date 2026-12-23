"""The work done for one bucket, in plain Python: no Spark, so it can be
tested anywhere. The routing rules themselves come from fadewatch.reference."""

import zlib
from collections.abc import Iterable

from fadewatch.contracts.schemas import MessageType
from fadewatch.reference.rules import apply_change, ip_version, visibility
from fadewatch.reference.schemas import ChangeKind, Observers, RouteChange

from .constants import BUCKET_TYPES, BUCKETS
from .errors import OutOfOrderError, UnknownPartitionError
from .schemas import BucketRow, BucketState, VisibilityRow


def bucket_of(*, prefix: str) -> int:
    """The bucket a prefix belongs to: CRC-32 of its text, modulo BUCKETS.

    Stable across processes and runs, unlike Python's hash(). The Spark job
    computes the same value with crc32(prefix) % BUCKETS.
    """
    return zlib.crc32(prefix.encode()) % BUCKETS


def advance(
    *,
    state: BucketState,
    rows: Iterable[BucketRow],
    observers: Observers,
    partitions: int,
    run_id: str,
    collector: str,
) -> list[VisibilityRow]:
    """Read a bucket's new rows, sorted by sequence, and apply every row that
    is safe to apply, in sequence order. Changes the state in place.

    The topic has `partitions` partitions, and each one carries its own copy
    of every MINUTE_END marker. A partition keeps its messages in order, so
    once its marker for a minute has arrived, so has everything it holds from
    before that marker. A row is therefore safe once every partition has
    delivered a marker with a larger sequence number. Until then it waits in
    the state; with one partition, only rows after the batch's last marker
    wait.

    Applying the safe rows, in sequence order:
    - A SNAPSHOT route adds its prefix to the watchlist and its peer to the
      prefix's routes.
    - An UPDATE changes routes only for prefixes already watched; changes to
      any other prefix are ignored.
    - A MINUTE_END returns the visibility of every watched prefix in the
      bucket for that minute, changed or not, each counted against the
      usable observers of its own address family.

    Rows of one message share a sequence number, and so do the copies of one
    marker. Within a partition, a smaller number than one already read stops
    the job.
    """
    _read(
        state=state,
        rows=rows,
        partitions=partitions,
        run_id=run_id,
        collector=collector,
    )
    output: list[VisibilityRow] = []
    for row in _take_safe(state=state, partitions=partitions):
        match row.message_type:
            case MessageType.MINUTE_END:
                output.extend(
                    _minute(
                        state=state,
                        row=row,
                        observers=observers,
                        run_id=run_id,
                        collector=collector,
                    )
                )
            case MessageType.SNAPSHOT:
                apply_change(state=state.routes, change=_change(row=row))
            case MessageType.UPDATE:
                if row.prefix in state.routes:
                    apply_change(state=state.routes, change=_change(row=row))
    return output


def _read(
    *,
    state: BucketState,
    rows: Iterable[BucketRow],
    partitions: int,
    run_id: str,
    collector: str,
) -> None:
    """Check each row's order and add it to the waiting rows, keeping one copy
    of each marker."""
    waiting_markers = {
        row.sequence
        for row in state.waiting
        if row.message_type == MessageType.MINUTE_END
    }
    for row in rows:
        _check_order(
            state=state,
            row=row,
            partitions=partitions,
            run_id=run_id,
            collector=collector,
        )
        if row.message_type == MessageType.MINUTE_END:
            state.last_marker[row.kafka_partition] = row.sequence
            if row.sequence in waiting_markers:
                continue  # another partition's copy of the same marker
            waiting_markers.add(row.sequence)
        elif (
            row.message_type == MessageType.UPDATE
            and state.applied_through >= 0
            and row.prefix not in state.routes
        ):
            # A marker has been applied, so the whole snapshot has been, and
            # the watchlist is final: this change would be ignored anyway.
            # Dropping it now keeps it out of the saved state.
            continue
        state.waiting.append(row)


def _take_safe(*, state: BucketState, partitions: int) -> list[BucketRow]:
    """Remove and return, in sequence order, the waiting rows that every
    partition has delivered a marker after."""
    safe = min(state.last_marker.get(p, -1) for p in range(partitions))
    if safe <= state.applied_through:
        return []
    ready = sorted(
        (row for row in state.waiting if row.sequence <= safe),
        key=lambda row: row.sequence,
    )
    state.waiting = [row for row in state.waiting if row.sequence > safe]
    state.applied_through = safe
    return ready


def _check_order(
    *,
    state: BucketState,
    row: BucketRow,
    partitions: int,
    run_id: str,
    collector: str,
) -> None:
    """Stop on a row from an unknown partition, an unexpected type, or one
    that breaks its partition's order.

    This check is enough: a row can only become safe after its partition's
    next marker, so a row that arrives after it was due would have to come
    after that marker in its partition, which this check refuses.
    """
    if not 0 <= row.kafka_partition < partitions:
        raise UnknownPartitionError(
            message=(
                f"{run_id}/{collector}: message {row.sequence} came from partition "
                f"{row.kafka_partition}, but the run's topic has {partitions}"
            )
        )
    if row.message_type not in BUCKET_TYPES:
        raise ValueError(f"unexpected message type in a bucket: {row.message_type!r}")
    last = state.last_sequence.get(row.kafka_partition, -1)
    if row.sequence < last:
        raise OutOfOrderError(
            message=(
                f"{run_id}/{collector}: sequence {row.sequence} arrived after "
                f"{last} in partition {row.kafka_partition}"
            )
        )
    state.last_sequence[row.kafka_partition] = row.sequence


def _change(*, row: BucketRow) -> RouteChange:
    if row.peer_ip is None or row.prefix is None or row.kind is None:
        raise ValueError(f"change {row.sequence} lacks a peer, prefix or kind")
    return RouteChange(
        event_time=row.event_time,
        peer_ip=row.peer_ip,
        prefix=row.prefix,
        kind=ChangeKind(row.kind),
    )


def _minute(
    *,
    state: BucketState,
    row: BucketRow,
    observers: Observers,
    run_id: str,
    collector: str,
) -> list[VisibilityRow]:
    rows = []
    for prefix, share in visibility(state=state.routes, observers=observers).items():
        version = ip_version(prefix=prefix)
        total = len(observers[version])
        rows.append(
            VisibilityRow(
                run_id=run_id,
                collector=collector,
                prefix=prefix,
                ip_version=int(version),
                minute=row.event_time,
                # visibility is (observers with a route) / total: this is exact.
                observers_with_route=round(share * total),
                usable_observers=total,
                visibility=share,
            )
        )
    return rows
