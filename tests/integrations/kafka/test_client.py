from types import SimpleNamespace
from typing import Any

import pytest

from fadewatch.integrations.kafka.client import KafkaPublisher
from fadewatch.integrations.kafka.constants import ANY_PARTITION, PRODUCER_GUARANTEES
from fadewatch.integrations.kafka.errors import (
    KafkaDeliveryError,
    KafkaFlushTimeoutError,
    KafkaTopicMissingError,
)
from fadewatch.integrations.kafka.settings import KafkaSettings


class FakeMessage:
    def __init__(self, *, topic: str) -> None:
        self._topic = topic

    def topic(self) -> str:
        return self._topic


class FakeProducer:
    """Queues messages and reports deliveries on poll, like librdkafka."""

    def __init__(
        self,
        *,
        full_times: int = 0,
        fail_values: tuple[bytes, ...] = (),
        stuck: int = 0,
        topics: dict[str, Any] | None = None,
    ) -> None:
        self.full_times = full_times
        self.fail_values = fail_values
        self.stuck = stuck
        self.topics = topics if topics is not None else {}
        self.queue: list[tuple[str, bytes, bytes, Any]] = []
        self.sent: list[tuple[str, bytes, bytes]] = []
        self.partitions: list[int] = []
        self.polls: list[float] = []

    def produce(
        self,
        *,
        topic: str,
        value: bytes,
        key: bytes,
        partition: int,
        on_delivery: Any,
    ) -> None:
        if self.full_times:
            self.full_times -= 1
            raise BufferError("queue full")
        self.partitions.append(partition)
        self.queue.append((topic, key, value, on_delivery))

    def poll(self, *, timeout: float) -> int:
        self.polls.append(timeout)
        served = 0
        while self.queue:
            topic, key, value, on_delivery = self.queue.pop(0)
            error = "broker said no" if value in self.fail_values else None
            if error is None:
                self.sent.append((topic, key, value))
            on_delivery(error, FakeMessage(topic=topic))
            served += 1
        return served

    def flush(self, *, timeout: float) -> int:
        self.poll(timeout=0)
        return self.stuck

    def list_topics(self, *, topic: str, timeout: float) -> Any:
        return SimpleNamespace(topics=self.topics)


def make(*, producer: FakeProducer) -> KafkaPublisher:
    return KafkaPublisher(settings=KafkaSettings(), producer=producer)


def test_messages_are_published_in_order() -> None:
    producer = FakeProducer()

    with make(producer=producer) as publisher:
        for number in range(3):
            publisher.publish(topic="t", key=b"k", value=bytes([number]))

    assert producer.sent == [
        ("t", b"k", b"\x00"),
        ("t", b"k", b"\x01"),
        ("t", b"k", b"\x02"),
    ]
    assert publisher.delivered == 3


def test_full_queue_is_drained_then_retried() -> None:
    producer = FakeProducer(full_times=2)

    with make(producer=producer) as publisher:
        publisher.publish(topic="t", key=b"k", value=b"v")

    assert producer.sent == [("t", b"k", b"v")]
    assert producer.polls[:2] == [0.5, 0.5]


def test_a_failed_delivery_stops_the_next_publish() -> None:
    producer = FakeProducer(fail_values=(b"bad",))
    publisher = make(producer=producer)
    publisher.publish(topic="t", key=b"k", value=b"bad")

    with pytest.raises(
        KafkaDeliveryError, match="delivery to t failed: broker said no"
    ):
        publisher.publish(topic="t", key=b"k", value=b"good")
    assert producer.sent == []


def test_a_failed_delivery_fails_the_flush() -> None:
    producer = FakeProducer(fail_values=(b"bad",))
    publisher = make(producer=producer)
    producer.queue.append(("t", b"k", b"bad", publisher._on_delivery))

    with pytest.raises(KafkaDeliveryError):
        publisher.flush()


def test_unconfirmed_messages_fail_the_flush() -> None:
    with pytest.raises(KafkaFlushTimeoutError, match="2 messages"):
        make(producer=FakeProducer(stuck=2)).flush()


def test_leaving_with_an_error_keeps_that_error() -> None:
    producer = FakeProducer(stuck=1)

    with pytest.raises(RuntimeError, match="original"), make(producer=producer):
        raise RuntimeError("original")


@pytest.mark.parametrize(
    "topics",
    [{}, {"bgp.raw.v1": SimpleNamespace(error="UNKNOWN_TOPIC_OR_PART")}],
    ids=["absent", "error"],
)
def test_missing_topic_is_reported(topics: dict[str, Any]) -> None:
    publisher = make(producer=FakeProducer(topics=topics))

    with pytest.raises(KafkaTopicMissingError, match="bgp.raw.v1 does not exist"):
        publisher.topic_partitions(topic="bgp.raw.v1")


def test_an_existing_topic_gives_its_partition_count() -> None:
    partitions = {n: SimpleNamespace(id=n) for n in range(6)}
    topics = {"bgp.raw.v1": SimpleNamespace(error=None, partitions=partitions)}

    publisher = make(producer=FakeProducer(topics=topics))

    assert publisher.topic_partitions(topic="bgp.raw.v1") == 6


def test_the_key_picks_the_partition_unless_one_is_given() -> None:
    producer = FakeProducer()

    with make(producer=producer) as publisher:
        publisher.publish(topic="t", key=b"k", value=b"by key")
        publisher.publish(topic="t", key=b"k", value=b"to 4", partition=4)

    assert producer.partitions == [ANY_PARTITION, 4]


def test_guarantees_are_fixed() -> None:
    assert PRODUCER_GUARANTEES == {
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "zstd",
    }


def test_settings_come_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    monkeypatch.setenv("KAFKA_RAW_TOPIC", "other.v1")

    settings = KafkaSettings()

    assert settings.bootstrap_servers == "kafka:9092"
    assert settings.raw_topic == "other.v1"


def test_compose_port_in_env_file_is_ignored(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / ".env").write_text("KAFKA_HOST_PORT=9095\n")
    monkeypatch.chdir(tmp_path)

    assert KafkaSettings().bootstrap_servers == "localhost:9094"
