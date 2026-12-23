"""Replay one incident from the RIS archive into Kafka.

Order is the point. Archive files are parsed in parallel, but messages are
published strictly in file order, and every message gets the next sequence
number. Each minute ends with a MINUTE_END marker, so consumers know when a
minute is complete.

A topic with several partitions keeps order only within each partition. The
message key sends all of a peer's messages to one partition, and each marker
is copied to every partition, so a consumer that has the marker from all of
them has every change before it.
"""

import logging
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import Executor, Future
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path

from fadewatch.contracts.bgp_raw import BgpRawMessage
from fadewatch.contracts.schemas import MessageType, Source
from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.integrations.ris.service import RisArchiveService
from fadewatch.reference.rules import ip_version, usable_observers_by_version
from fadewatch.reference.schemas import IpVersion

from .constants import DEFAULT_EXECUTOR, FILES_AHEAD_PER_WORKER, RUN_SPECIFIC_FIELDS
from .errors import EmptyFileError, TopicChangedError
from .mrt import BgpkitReader
from .protocols import Archive, Publisher, Reader
from .runs import create_run_dir, write_metadata
from .schemas import (
    ChangeGroup,
    Incident,
    MinuteEnd,
    ParsedUpdates,
    RunCounts,
    RunMetadata,
    RunStatus,
)
from .settings import ReplaySettings
from .timeline import with_minute_markers

logger = logging.getLogger(__name__)


class ReplayProducer:
    def __init__(
        self,
        *,
        settings: ReplaySettings,
        kafka: KafkaSettings,
        archive: Archive,
        publisher: Publisher,
        reader: Reader | None = None,
        executor_factory: Callable[..., Executor] = DEFAULT_EXECUTOR,
    ) -> None:
        self._settings = settings
        self._kafka = kafka
        self._archive = archive
        self._publisher = publisher
        self._reader: Reader = reader or BgpkitReader()
        self._executor_factory = executor_factory

    def run(
        self, *, incident: Incident, run_id: str, speed: float | None
    ) -> RunMetadata:
        """Replay the incident as run_id. speed=None publishes as fast as
        possible; 60 plays one hour of events per minute."""
        topic = self._kafka.raw_topic
        partitions = self._publisher.topic_partitions(topic=topic)
        snapshot_file = RisArchiveService.snapshot_file(
            collector=incident.collector, at=incident.snapshot
        )
        if snapshot_file.start != incident.snapshot:
            raise ValueError(
                f"{incident.name}: snapshot must be a snapshot time; the one "
                f"before {incident.snapshot.isoformat()} is "
                f"{snapshot_file.start.isoformat()}"
            )
        update_files = RisArchiveService.update_files(
            collector=incident.collector, start=incident.snapshot, end=incident.end
        )
        run_dir = create_run_dir(runs_dir=self._settings.runs_dir, run_id=run_id)
        started_at = datetime.now(UTC)
        logger.info(
            "Run %s: %d update files, to %s (%d partitions)",
            run_id,
            len(update_files),
            topic,
            partitions,
        )
        downloaded = self._archive.download_all(
            files=[snapshot_file, *update_files], data_dir=self._settings.data_dir
        )
        paths = [item.path for item in downloaded]

        workers = self._settings.parse_workers
        with self._executor_factory(max_workers=workers) as executor:
            snapshot_job = executor.submit(
                self._reader.read_snapshot,
                path=paths[0],
                watched_asns=frozenset(incident.watched_networks),
            )
            # Update files start parsing now, while the snapshot is read.
            parsed_files = self._parse_in_order(executor=executor, paths=paths[1:])
            snapshot = snapshot_job.result()
            if not snapshot.table_sizes[IpVersion.V4]:
                raise EmptyFileError(message=f"{paths[0]} holds no IPv4 routes")
            observers = usable_observers_by_version(table_sizes=snapshot.table_sizes)
            metadata = RunMetadata(
                run_id=run_id,
                status=RunStatus.RUNNING,
                incident=incident,
                topic=topic,
                partitions=partitions,
                started_at=started_at,
                snapshot_file=snapshot_file.name,
                update_files=len(update_files),
                peers={v: len(sizes) for v, sizes in snapshot.table_sizes.items()},
                observers={v: sorted(peers) for v, peers in observers.items()},
                watched_prefixes=snapshot.watched_prefixes,
            )
            write_metadata(run_dir=run_dir, metadata=metadata)
            for version in IpVersion:
                logger.info(
                    "Snapshot IPv%d: %d of %d peers usable, %d watched prefixes",
                    version,
                    len(observers[version]),
                    len(snapshot.table_sizes[version]),
                    sum(
                        1
                        for prefix in snapshot.watched_prefixes
                        if ip_version(prefix=prefix) == version
                    ),
                )
            logger.info("Snapshot: %d routes to watched prefixes", len(snapshot.routes))

            emitter = _Emitter(
                publisher=self._publisher,
                topic=topic,
                partitions=partitions,
                run_id=run_id,
                incident=incident,
                speed=speed,
            )
            for route in snapshot.routes:
                emitter.emit(
                    message_type=MessageType.SNAPSHOT,
                    event_time=incident.snapshot,
                    peer_ip=route.peer_ip,
                    peer_asn=route.peer_asn,
                    announcements=(route.prefix,),
                    as_path=route.as_path,
                    origin_asns=route.origin_asns,
                )
            events = (
                (datetime.fromtimestamp(group.timestamp, UTC), group)
                for parsed in self._checked(parsed_files=parsed_files, emitter=emitter)
                for group in parsed.groups
            )
            for item in with_minute_markers(
                events=events, start=incident.snapshot, end=incident.end
            ):
                if isinstance(item, MinuteEnd):
                    emitter.emit(
                        message_type=MessageType.MINUTE_END, event_time=item.minute
                    )
                else:
                    emitter.emit_group(event_time=item[0], group=item[1])

        self._publisher.flush()
        now = self._publisher.topic_partitions(topic=topic)
        if now != partitions:
            raise TopicChangedError(
                message=f"{topic} went from {partitions} to {now} partitions "
                f"during run {run_id}; replay it as a new run"
            )
        metadata = metadata.model_copy(
            update={
                "status": RunStatus.COMPLETE,
                "finished_at": datetime.now(UTC),
                "counts": emitter.counts,
                "content_sha256": emitter.digest.hexdigest(),
            }
        )
        write_metadata(run_dir=run_dir, metadata=metadata)
        return metadata

    def _parse_in_order(
        self, *, executor: Executor, paths: list[Path]
    ) -> Iterator[ParsedUpdates]:
        """Parse files in parallel and hand them back in their original order,
        with at most a few files parsed ahead, so memory stays bounded."""
        window = self._settings.parse_workers * FILES_AHEAD_PER_WORKER
        waiting = iter(paths)
        pending: deque[Future[ParsedUpdates]] = deque()

        def submit_next() -> None:
            path = next(waiting, None)
            if path is not None:
                pending.append(
                    executor.submit(
                        self._reader.read_updates,
                        path=path,
                        max_prefixes=self._settings.max_prefixes_per_message,
                    )
                )

        for _ in range(window):
            submit_next()

        def results() -> Iterator[ParsedUpdates]:
            while pending:
                job = pending.popleft()
                submit_next()
                yield job.result()

        return results()

    @staticmethod
    def _checked(
        *, parsed_files: Iterable[ParsedUpdates], emitter: "_Emitter"
    ) -> Iterator[ParsedUpdates]:
        """Stop at an empty file; log progress after each one."""
        for parsed in parsed_files:
            if parsed.changes == 0:
                raise EmptyFileError(
                    message=f"{parsed.file_name} holds no route changes"
                )
            grouped = sum(len(group.prefixes) for group in parsed.groups)
            if grouped != parsed.changes:
                raise AssertionError(
                    f"{parsed.file_name}: {grouped} prefixes grouped from "
                    f"{parsed.changes} changes"
                )
            yield parsed
            logger.info(
                "%s: %d changes; %d messages so far",
                parsed.file_name,
                parsed.changes,
                emitter.counts.messages,
            )


class _Emitter:
    """Builds, numbers, checksums and publishes messages, one at a time."""

    def __init__(
        self,
        *,
        publisher: Publisher,
        topic: str,
        partitions: int,
        run_id: str,
        incident: Incident,
        speed: float | None,
    ) -> None:
        self._publisher = publisher
        self._topic = topic
        self._partitions = partitions
        self._run_id = run_id
        self._collector = incident.collector
        self._start = incident.snapshot
        self._speed = speed
        self._wall_start = time.monotonic()
        self._sequence = 0
        self.digest = sha256()
        self.counts = RunCounts()

    def emit_group(self, *, event_time: datetime, group: ChangeGroup) -> None:
        announce = group.kind == "A"
        self.emit(
            message_type=MessageType.UPDATE,
            event_time=event_time,
            peer_ip=group.peer_ip,
            peer_asn=group.peer_asn,
            announcements=group.prefixes if announce else (),
            withdrawals=() if announce else group.prefixes,
            as_path=group.as_path,
            origin_asns=group.origin_asns,
        )

    def emit(
        self,
        *,
        message_type: MessageType,
        event_time: datetime,
        peer_ip: str | None = None,
        peer_asn: int | None = None,
        announcements: Iterable[str] = (),
        withdrawals: Iterable[str] = (),
        as_path: str | None = None,
        origin_asns: Iterable[int] = (),
    ) -> None:
        self._wait_until(event_time=event_time)
        message = BgpRawMessage(
            run_id=self._run_id,
            source=Source.RIS_MRT,
            message_type=message_type,
            collector=self._collector,
            peer_ip=peer_ip,
            peer_asn=peer_asn,
            peer_state=None,
            event_time=event_time,
            ingest_time=datetime.now(UTC),
            sequence=self._sequence,
            announcements=list(announcements),
            withdrawals=list(withdrawals),
            as_path=as_path,
            origin_asns=list(origin_asns),
        )
        key, value = message.kafka_key(), message.encode()
        if message_type == MessageType.MINUTE_END:
            # One copy per partition, all with the same sequence number.
            for partition in range(self._partitions):
                self._publisher.publish(
                    topic=self._topic, key=key, value=value, partition=partition
                )
        else:
            self._publisher.publish(topic=self._topic, key=key, value=value)
        self.digest.update(
            message.model_dump_json(exclude=RUN_SPECIFIC_FIELDS).encode() + b"\n"
        )
        self._sequence += 1
        self._count(message=message)

    def _count(self, *, message: BgpRawMessage) -> None:
        match message.message_type:
            case MessageType.SNAPSHOT:
                self.counts.snapshot_messages += 1
            case MessageType.UPDATE:
                self.counts.update_messages += 1
                self.counts.route_changes += len(message.announcements) + len(
                    message.withdrawals
                )
            case MessageType.MINUTE_END:
                self.counts.minute_end_messages += 1

    def _wait_until(self, *, event_time: datetime) -> None:
        """At a set speed, wait until this event is due."""
        if self._speed is None:
            return
        due = (event_time - self._start).total_seconds() / self._speed
        delay = self._wall_start + due - time.monotonic()
        if delay > 0:
            time.sleep(delay)
