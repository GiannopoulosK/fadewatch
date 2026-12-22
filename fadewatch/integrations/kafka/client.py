"""A Kafka producer that stops at the first lost message instead of carrying on."""

from types import TracebackType
from typing import Self

from confluent_kafka import KafkaError, Message, Producer

from .constants import PRODUCER_GUARANTEES, QUEUE_FULL_WAIT_SECONDS
from .errors import KafkaDeliveryError, KafkaFlushTimeoutError, KafkaTopicMissingError
from .protocols import ProducerLike
from .settings import KafkaSettings


class KafkaPublisher:
    """Publish messages with acks=all, idempotence and zstd compression.

    Sending is asynchronous: publish only queues a message, and the broker's
    answer arrives later in a delivery report. The first failed report is
    kept, and the next publish or flush raises KafkaDeliveryError. Idempotence
    keeps the order within a partition even when the client retries.

    Use it as a context manager: leaving the block normally waits until every
    message is confirmed.
    """

    def __init__(
        self, *, settings: KafkaSettings, producer: ProducerLike | None = None
    ) -> None:
        self._settings = settings
        self._producer: ProducerLike = producer or Producer(
            {
                "bootstrap.servers": settings.bootstrap_servers,
                "client.id": settings.client_id,
                "linger.ms": settings.linger_ms,
                **PRODUCER_GUARANTEES,
            }
        )
        self._failure: str | None = None
        self.delivered = 0

    def check_topic(self, *, topic: str) -> None:
        """Raise KafkaTopicMissingError unless the broker has this topic."""
        metadata = self._producer.list_topics(
            topic=topic, timeout=self._settings.timeout_seconds
        )
        found = metadata.topics.get(topic)
        if found is None or found.error is not None:
            raise KafkaTopicMissingError(
                message=f"topic {topic} does not exist on "
                f"{self._settings.bootstrap_servers}"
            )

    def publish(self, *, topic: str, key: bytes, value: bytes) -> None:
        """Queue one message, after checking no earlier message was lost."""
        self._raise_if_failed()
        while True:
            try:
                self._producer.produce(
                    topic=topic, value=value, key=key, on_delivery=self._on_delivery
                )
                break
            except BufferError:
                # The local queue is full: let it drain, then try again.
                self._producer.poll(timeout=QUEUE_FULL_WAIT_SECONDS)
        # Serve delivery reports that have arrived, without waiting.
        self._producer.poll(timeout=0)

    def flush(self) -> None:
        """Wait until every queued message is confirmed, or raise."""
        remaining = self._producer.flush(timeout=self._settings.timeout_seconds)
        self._raise_if_failed()
        if remaining:
            raise KafkaFlushTimeoutError(
                message=f"{remaining} messages still unconfirmed after "
                f"{self._settings.timeout_seconds} s"
            )

    def _on_delivery(self, error: KafkaError | None, message: Message, /) -> None:
        # Positional: confluent-kafka calls delivery reports positionally.
        if error is None:
            self.delivered += 1
        elif self._failure is None:
            self._failure = f"delivery to {message.topic()} failed: {error}"

    def _raise_if_failed(self) -> None:
        if self._failure is not None:
            raise KafkaDeliveryError(message=self._failure)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if exc_type is None:
            self.flush()
        else:
            # Already failing: give queued messages a chance, but do not hide
            # the original error behind a new one.
            self._producer.flush(timeout=self._settings.timeout_seconds)
