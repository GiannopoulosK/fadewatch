"""The work done for one bucket, in plain Python: no Spark, so it can be
tested anywhere. The routing rules themselves come from fadewatch.reference."""

import zlib
from collections.abc import Iterable

from fadewatch.contracts.schemas import MessageType
from fadewatch.reference.rules import apply_change, visibility
from fadewatch.reference.schemas import ChangeKind, RouteChange

from .constants import BUCKETS
from .errors import OutOfOrderError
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
    observers: frozenset[str],
    run_id: str,
    collector: str,
) -> list[VisibilityRow]:
    """Apply a bucket's rows, sorted by sequence, to its state, in place.

    - A SNAPSHOT route adds its prefix to the watchlist and its peer to the
      prefix's routes.
    - An UPDATE changes routes only for prefixes already watched; changes to
      any other prefix are ignored.
    - A MINUTE_END returns the visibility of every watched prefix in the
      bucket for that minute, changed or not.

    Rows of one message share a sequence number, so equal numbers are fine;
    a smaller number than one already applied stops the job.
    """
    output: list[VisibilityRow] = []
    for row in rows:
        if row.sequence < state.last_sequence:
            raise OutOfOrderError(
                message=(
                    f"{run_id}/{collector}: sequence {row.sequence} arrived after "
                    f"{state.last_sequence}"
                )
            )
        state.last_sequence = row.sequence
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
            case other:
                raise ValueError(f"unexpected message type in a bucket: {other!r}")
    return output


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
    observers: frozenset[str],
    run_id: str,
    collector: str,
) -> list[VisibilityRow]:
    total = len(observers)
    return [
        VisibilityRow(
            run_id=run_id,
            collector=collector,
            prefix=prefix,
            minute=row.event_time,
            # visibility is (observers with a route) / total, so this is exact.
            observers_with_route=round(share * total),
            usable_observers=total,
            visibility=share,
        )
        for prefix, share in visibility(state=state.routes, observers=observers).items()
    ]
