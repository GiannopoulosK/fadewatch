import json
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from fadewatch.contracts.bgp_raw import BgpRawMessage
from fadewatch.contracts.schemas import MessageType
from fadewatch.integrations.kafka.errors import (
    KafkaDeliveryError,
    KafkaTopicMissingError,
)
from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.integrations.ris.schemas import DownloadedFile, RisArchiveFile
from fadewatch.integrations.ris.service import RisArchiveService
from fadewatch.producers.replay.errors import (
    EmptyFileError,
    RunExistsError,
    TopicChangedError,
)
from fadewatch.producers.replay.producer import ReplayProducer
from fadewatch.producers.replay.runs import next_run_id
from fadewatch.producers.replay.schemas import (
    ChangeGroup,
    Incident,
    IncidentRole,
    ParsedSnapshot,
    ParsedUpdates,
    RunStatus,
    SnapshotRoute,
)
from fadewatch.producers.replay.settings import ReplaySettings
from fadewatch.reference.schemas import IpVersion

START = datetime(2021, 10, 4, 8, 0, tzinfo=UTC)
INCIDENT = Incident(
    name="test",
    description="test",
    role=IncidentRole.TUNING,
    collector="rrc00",
    snapshot=START,
    end=START + timedelta(minutes=10),
    watched_networks={32934: "Facebook"},
)


def ts(*, minutes: int, seconds: int = 0) -> float:
    return (START + timedelta(minutes=minutes, seconds=seconds)).timestamp()


def group(
    *, at: float, kind: str = "A", peer: str = "10.0.0.1", prefixes: tuple[str, ...]
) -> ChangeGroup:
    announce = kind == "A"
    return ChangeGroup(
        timestamp=at,
        kind=kind,
        peer_ip=peer,
        peer_asn=3333,
        as_path="3333 32934" if announce else None,
        origin_asns=(32934,) if announce else (),
        prefixes=prefixes,
    )


SNAPSHOT = ParsedSnapshot(
    table_sizes={
        IpVersion.V4: {"10.0.0.1": 100, "10.0.0.2": 90, "10.0.0.3": 10},
        IpVersion.V6: {"2001:db8::1": 20, "2001:db8::2": 5},
    },
    watched_prefixes={"157.240.0.0/16": 32934, "129.134.30.0/24": 32934},
    routes=[
        SnapshotRoute(
            peer_ip=peer,
            peer_asn=3333,
            prefix=prefix,
            as_path="3333 32934",
            origin_asns=(32934,),
        )
        for peer in ("10.0.0.1", "10.0.0.2")
        for prefix in ("157.240.0.0/16", "129.134.30.0/24")
    ],
)
# Two five-minute files: changes in minutes 0, 3 and 7, nothing elsewhere.
UPDATES = {
    "updates.20211004.0800.gz": [
        group(at=ts(minutes=0, seconds=1), kind="W", prefixes=("129.134.30.0/24",)),
        group(at=ts(minutes=0, seconds=1), prefixes=("1.0.0.0/24", "2.0.0.0/24")),
        group(at=ts(minutes=3), peer="10.0.0.2", prefixes=("129.134.30.0/24",)),
    ],
    "updates.20211004.0805.gz": [
        group(at=ts(minutes=7, seconds=59), kind="W", prefixes=("157.240.0.0/16",)),
    ],
}


class FakeArchive:
    def __init__(self) -> None:
        self.requested: list[str] = []

    def download_all(
        self, *, files: Iterable[RisArchiveFile], data_dir: Path
    ) -> list[DownloadedFile]:
        result = []
        for file in files:
            self.requested.append(file.name)
            result.append(
                DownloadedFile(
                    file=file,
                    url=f"https://example.org/{file.archive_path}",
                    path=RisArchiveService.local_path(data_dir=data_dir, file=file),
                    size_bytes=1,
                    downloaded=False,
                )
            )
        return result


class FakeReader:
    def __init__(self, *, updates: dict[str, list[ChangeGroup]]) -> None:
        self.updates = updates

    def read_snapshot(
        self, *, path: Path, watched_asns: frozenset[int]
    ) -> ParsedSnapshot:
        assert path.name == "bview.20211004.0800.gz"
        assert watched_asns == frozenset({32934})
        return SNAPSHOT

    def read_updates(self, *, path: Path, max_prefixes: int) -> ParsedUpdates:
        groups = self.updates[path.name]
        changes = sum(len(g.prefixes) for g in groups)
        return ParsedUpdates(file_name=path.name, changes=changes, groups=groups)


class FakePublisher:
    def __init__(
        self, *, topics: tuple[str, ...] = ("bgp.raw.v1",), partitions: int = 1
    ) -> None:
        self.topics = topics
        self.partitions = partitions
        self.sent: list[tuple[str, bytes, bytes]] = []
        # The partition asked for with each message in sent; None: by key.
        self.targets: list[int | None] = []
        self.flushed = False

    def topic_partitions(self, *, topic: str) -> int:
        if topic not in self.topics:
            raise KafkaTopicMissingError(message=f"topic {topic} does not exist")
        return self.partitions

    def publish(
        self, *, topic: str, key: bytes, value: bytes, partition: int | None = None
    ) -> None:
        self.sent.append((topic, key, value))
        self.targets.append(partition)

    def flush(self) -> None:
        self.flushed = True

    def messages(self) -> list[BgpRawMessage]:
        return [BgpRawMessage.decode(payload=value) for _, _, value in self.sent]


def make(
    *,
    tmp_path: Path,
    publisher: FakePublisher,
    updates: dict[str, list[ChangeGroup]] | None = None,
) -> ReplayProducer:
    return ReplayProducer(
        settings=ReplaySettings(data_dir=tmp_path / "data", runs_dir=tmp_path / "runs"),
        kafka=KafkaSettings(),
        archive=FakeArchive(),
        publisher=publisher,
        reader=FakeReader(updates=UPDATES if updates is None else updates),
        executor_factory=ThreadPoolExecutor,
    )


def test_replay_publishes_snapshot_updates_and_markers_in_order(tmp_path: Path) -> None:
    publisher = FakePublisher()

    metadata = make(tmp_path=tmp_path, publisher=publisher).run(
        incident=INCIDENT, run_id="test-r1", speed=None
    )

    messages = publisher.messages()
    assert [m.sequence for m in messages] == list(range(len(messages)))
    assert {topic for topic, _, _ in publisher.sent} == {"bgp.raw.v1"}
    assert publisher.flushed
    shape = [
        f"END {m.event_time:%M}"
        if m.message_type == MessageType.MINUTE_END
        else f"{m.message_type} {m.event_time:%M:%S}"
        for m in messages
    ]
    assert shape == [
        "SNAPSHOT 00:00", "SNAPSHOT 00:00", "SNAPSHOT 00:00", "SNAPSHOT 00:00",
        "UPDATE 00:01", "UPDATE 00:01", "END 00",
        "END 01", "END 02", "UPDATE 03:00", "END 03",
        "END 04", "END 05", "END 06", "UPDATE 07:59", "END 07",
        "END 08", "END 09",
    ]  # fmt: skip
    assert metadata.status == RunStatus.COMPLETE
    assert metadata.counts.snapshot_messages == 4
    assert metadata.counts.update_messages == 4
    assert metadata.counts.minute_end_messages == 10
    assert metadata.counts.route_changes == 5
    assert metadata.counts.messages == len(messages)


def test_messages_carry_the_run_and_the_key(tmp_path: Path) -> None:
    publisher = FakePublisher()

    make(tmp_path=tmp_path, publisher=publisher).run(
        incident=INCIDENT, run_id="test-r1", speed=None
    )

    first_update = publisher.messages()[4]
    assert first_update.run_id == "test-r1"
    assert first_update.withdrawals == ["129.134.30.0/24"]
    assert first_update.as_path is None
    assert publisher.sent[4][1] == b"test-r1|rrc00|10.0.0.1"
    assert publisher.sent[6][1] == b"test-r1|rrc00|"


def test_metadata_records_observers_and_watched_prefixes(tmp_path: Path) -> None:
    make(tmp_path=tmp_path, publisher=FakePublisher()).run(
        incident=INCIDENT, run_id="test-r1", speed=None
    )

    saved = json.loads((tmp_path / "runs" / "test-r1" / "metadata.json").read_text())
    assert saved["status"] == "complete"
    assert saved["peers"] == {"4": 3, "6": 2}
    assert saved["observers"] == {"4": ["10.0.0.1", "10.0.0.2"], "6": ["2001:db8::1"]}
    assert saved["watched_prefixes"] == {
        "157.240.0.0/16": 32934,
        "129.134.30.0/24": 32934,
    }
    assert saved["update_files"] == 2
    assert saved["snapshot_file"] == "bview.20211004.0800.gz"


def test_two_runs_publish_the_same_content(tmp_path: Path) -> None:
    first, second = FakePublisher(), FakePublisher()
    producer_one = make(tmp_path=tmp_path, publisher=first)
    producer_two = make(tmp_path=tmp_path, publisher=second)

    one = producer_one.run(incident=INCIDENT, run_id="test-r1", speed=None)
    two = producer_two.run(incident=INCIDENT, run_id="test-r2", speed=None)

    assert one.content_sha256 == two.content_sha256
    assert first.sent != second.sent  # run_id and ingest_time differ
    strip = {"run_id", "ingest_time"}
    assert [m.model_dump(exclude=strip) for m in first.messages()] == [
        m.model_dump(exclude=strip) for m in second.messages()
    ]


def test_different_content_gives_a_different_checksum(tmp_path: Path) -> None:
    changed = dict(UPDATES)
    changed["updates.20211004.0805.gz"] = [
        group(at=ts(minutes=7, seconds=59), kind="W", prefixes=("129.134.30.0/24",))
    ]

    one = make(tmp_path=tmp_path, publisher=FakePublisher()).run(
        incident=INCIDENT, run_id="test-r1", speed=None
    )
    two = make(tmp_path=tmp_path, publisher=FakePublisher(), updates=changed).run(
        incident=INCIDENT, run_id="test-r2", speed=None
    )

    assert one.content_sha256 != two.content_sha256


def test_an_empty_update_file_stops_the_run(tmp_path: Path) -> None:
    updates = dict(UPDATES)
    updates["updates.20211004.0805.gz"] = []
    publisher = FakePublisher()

    with pytest.raises(EmptyFileError, match=r"updates.20211004.0805.gz holds no"):
        make(tmp_path=tmp_path, publisher=publisher, updates=updates).run(
            incident=INCIDENT, run_id="test-r1", speed=None
        )

    saved = json.loads((tmp_path / "runs" / "test-r1" / "metadata.json").read_text())
    assert saved["status"] == "running"
    assert not publisher.flushed


class FailingPublisher(FakePublisher):
    """Kafka goes away after a few messages."""

    def __init__(self, *, fail_after: int) -> None:
        super().__init__()
        self.fail_after = fail_after

    def publish(
        self, *, topic: str, key: bytes, value: bytes, partition: int | None = None
    ) -> None:
        if len(self.sent) == self.fail_after:
            raise KafkaDeliveryError(message="broker went away")
        super().publish(topic=topic, key=key, value=value, partition=partition)


def test_an_interrupted_run_stays_running_and_the_next_gets_a_new_id(
    tmp_path: Path,
) -> None:
    publisher = FailingPublisher(fail_after=3)

    with pytest.raises(KafkaDeliveryError):
        make(tmp_path=tmp_path, publisher=publisher).run(
            incident=INCIDENT, run_id="test-r1", speed=None
        )

    saved = json.loads((tmp_path / "runs" / "test-r1" / "metadata.json").read_text())
    assert saved["status"] == "running"
    assert saved["finished_at"] is None
    assert len(publisher.sent) == 3
    # The restart is a new run; the incomplete one is kept, never reused.
    assert next_run_id(runs_dir=tmp_path / "runs", incident="test") == "test-r2"


def test_a_missing_topic_stops_before_anything_happens(tmp_path: Path) -> None:
    with pytest.raises(KafkaTopicMissingError):
        make(tmp_path=tmp_path, publisher=FakePublisher(topics=())).run(
            incident=INCIDENT, run_id="test-r1", speed=None
        )

    assert not (tmp_path / "runs").exists()


def test_a_run_id_cannot_be_replayed_into(tmp_path: Path) -> None:
    make(tmp_path=tmp_path, publisher=FakePublisher()).run(
        incident=INCIDENT, run_id="test-r1", speed=None
    )

    with pytest.raises(RunExistsError):
        make(tmp_path=tmp_path, publisher=FakePublisher()).run(
            incident=INCIDENT, run_id="test-r1", speed=None
        )


def test_snapshot_time_must_be_a_snapshot(tmp_path: Path) -> None:
    incident = INCIDENT.model_copy(update={"snapshot": START + timedelta(hours=1)})

    with pytest.raises(ValueError, match="snapshot must be a snapshot time"):
        make(tmp_path=tmp_path, publisher=FakePublisher()).run(
            incident=incident, run_id="test-r1", speed=None
        )


def test_speed_spaces_messages_by_event_time(tmp_path: Path) -> None:
    # Ten minutes of events at 6000 times real time take about 0.1 s.
    publisher = FakePublisher()
    began = datetime.now(UTC)

    make(tmp_path=tmp_path, publisher=publisher).run(
        incident=INCIDENT, run_id="test-r1", speed=6000
    )

    elapsed = (datetime.now(UTC) - began).total_seconds()
    assert 0.07 <= elapsed < 2


def test_markers_go_to_every_partition_and_changes_by_key(tmp_path: Path) -> None:
    one, three = FakePublisher(), FakePublisher(partitions=3)

    first = make(tmp_path=tmp_path, publisher=one).run(
        incident=INCIDENT, run_id="test-r1", speed=None
    )
    second = make(tmp_path=tmp_path, publisher=three).run(
        incident=INCIDENT, run_id="test-r2", speed=None
    )

    messages = three.messages()
    markers = [
        (m.sequence, target)
        for m, target in zip(messages, three.targets, strict=True)
        if m.message_type == MessageType.MINUTE_END
    ]
    # 10 markers, each sent 3 times in a row with one sequence number.
    assert len(markers) == 30
    assert [target for _, target in markers] == [0, 1, 2] * 10
    assert len({sequence for sequence, _ in markers}) == 10
    others = [
        target
        for m, target in zip(messages, three.targets, strict=True)
        if m.message_type != MessageType.MINUTE_END
    ]
    assert set(others) == {None}
    # The run itself is the same: same counts, same checksum.
    assert second.partitions == 3
    assert first.partitions == 1
    assert second.counts == first.counts
    assert second.content_sha256 == first.content_sha256


class GrowingPublisher(FakePublisher):
    """Someone adds a partition to the topic while the run is publishing."""

    def publish(
        self, *, topic: str, key: bytes, value: bytes, partition: int | None = None
    ) -> None:
        super().publish(topic=topic, key=key, value=value, partition=partition)
        self.partitions = 3


def test_a_partition_added_during_the_run_leaves_it_incomplete(
    tmp_path: Path,
) -> None:
    with pytest.raises(TopicChangedError, match="from 2 to 3 partitions"):
        make(tmp_path=tmp_path, publisher=GrowingPublisher(partitions=2)).run(
            incident=INCIDENT, run_id="test-r1", speed=None
        )

    saved = json.loads((tmp_path / "runs" / "test-r1" / "metadata.json").read_text())
    assert saved["status"] == "running"
    assert saved["partitions"] == 2
