class StateJobError(Exception):
    """Base class for state job errors."""

    def __init__(self, *, message: str) -> None:
        super().__init__(message)


class OutOfOrderError(StateJobError):
    """A message arrived with a smaller sequence number than one already
    applied to the same bucket. Applying it would break the original order,
    and with it the visibility of every later minute."""


class UnknownPartitionError(StateJobError):
    """A message came from a Kafka partition the run's metadata does not count
    (the topic grew after the run started). Its minute markers cannot all be
    expected, so no minute could be closed safely."""


class StateLayoutError(StateJobError):
    """Saved state has another version or bucket count than this code. Reading
    it anyway would silently lose or misplace routes."""


class RunMetadataError(StateJobError):
    """A run's metadata is missing or incomplete, so its usable observers or
    its prefixes' owners are not known."""


class MissingOwnerError(StateJobError):
    """A watched prefix has no owner in the run's metadata. Its rows would be
    left out of the network table, hiding part of that network."""
