"""A topic with several partitions, simulated: where the replay producer puts
each message, and micro-batches that read the partitions at uneven speeds."""

import random
import zlib
from collections.abc import Sequence
from typing import NamedTuple

from fadewatch.contracts.bgp_raw import BgpRawMessage
from fadewatch.contracts.schemas import MessageType
from fadewatch.reference.schemas import ChangeKind
from fadewatch.streaming.state.constants import IPV6_SEPARATOR
from fadewatch.streaming.state.schemas import BucketRow


class KafkaRecord(NamedTuple):
    partition: int
    message: BgpRawMessage


def to_partitions(
    *, messages: Sequence[BgpRawMessage], partitions: int
) -> list[KafkaRecord]:
    """Each change to the partition its key hashes to, each marker to every
    partition, in the order the producer sends them."""
    records: list[KafkaRecord] = []
    for message in messages:
        if message.message_type == MessageType.MINUTE_END:
            records.extend(
                KafkaRecord(partition=partition, message=message)
                for partition in range(partitions)
            )
        else:
            partition = zlib.crc32(message.kafka_key()) % partitions
            records.append(KafkaRecord(partition=partition, message=message))
    return records


def uneven_batches(
    *, records: Sequence[KafkaRecord], batches: int, seed: int
) -> list[list[KafkaRecord]]:
    """Split records into micro-batches that read each partition at its own
    pace: every batch takes a random number of the next records of each
    partition, so one partition can be minutes ahead of another. Order within
    a partition is kept, as Kafka keeps it."""
    rng = random.Random(seed)  # test data, not security
    queues: dict[int, list[KafkaRecord]] = {}
    for record in records:
        queues.setdefault(record.partition, []).append(record)
    result = []
    for number in range(batches):
        batch: list[KafkaRecord] = []
        for queue in queues.values():
            left = batches - number
            take = len(queue) if left == 1 else rng.randint(0, 2 * len(queue) // left)
            batch.extend(queue[:take])
            del queue[:take]
        result.append(batch)
    return result


def bucket_rows(*, records: Sequence[KafkaRecord]) -> list[BucketRow]:
    """The records as the bucket function sees them, in sequence order (the
    updater sorts each batch), every prefix in one bucket, IPv6 left out."""
    rows: list[BucketRow] = []
    for partition, message in records:
        if message.message_type == MessageType.MINUTE_END:
            changes: list[tuple[str | None, str | None]] = [(None, None)]
        else:
            changes = [
                (prefix, kind.value)
                for kind, prefixes in (
                    (ChangeKind.ANNOUNCE, message.announcements),
                    (ChangeKind.WITHDRAW, message.withdrawals),
                )
                for prefix in prefixes
                if IPV6_SEPARATOR not in prefix
            ]
        rows.extend(
            BucketRow(
                message_type=message.message_type,
                sequence=message.sequence,
                event_time=message.event_time,
                peer_ip=message.peer_ip,
                prefix=prefix,
                kind=kind,
                kafka_partition=partition,
            )
            for prefix, kind in changes
        )
    return sorted(rows, key=lambda row: row.sequence)
