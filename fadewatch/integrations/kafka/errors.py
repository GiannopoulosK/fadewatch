class KafkaIntegrationError(Exception):
    """Base class for Kafka errors raised by this project."""

    def __init__(self, *, message: str) -> None:
        super().__init__(message)


class KafkaTopicMissingError(KafkaIntegrationError):
    """The topic does not exist. Topics are created on purpose (automatic
    creation is off), so a missing one usually means a typo or a broker that
    was never set up."""


class KafkaDeliveryError(KafkaIntegrationError):
    """The broker did not accept a message. A replay with a hole in it would
    give wrong results, so the producer stops instead of carrying on."""


class KafkaFlushTimeoutError(KafkaIntegrationError):
    """Messages were still waiting to be sent when the time ran out."""
