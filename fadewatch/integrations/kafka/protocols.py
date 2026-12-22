from typing import Any, Protocol


class ProducerLike(Protocol):
    """The parts of confluent_kafka.Producer that KafkaPublisher uses."""

    def produce(
        self, *, topic: str, value: bytes, key: bytes, on_delivery: Any
    ) -> None:
        """Queue a message; raise BufferError when the local queue is full."""

    def poll(self, *, timeout: float) -> int:
        """Serve delivery reports for this long at most."""

    def flush(self, *, timeout: float) -> int:
        """Wait for queued messages; return how many are still waiting."""

    def list_topics(self, *, topic: str, timeout: float) -> Any:
        """Return cluster metadata for one topic."""
