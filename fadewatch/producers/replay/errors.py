class ReplayError(Exception):
    """Base class for replay errors."""

    def __init__(self, *, message: str) -> None:
        super().__init__(message)


class IncidentNotFoundError(ReplayError):
    """No incident file with that name."""


class HeldOutIncidentError(ReplayError):
    """The incident is held out for the final evaluation. Replaying it before
    the detection rules are frozen would let its results influence tuning."""


class RunExistsError(ReplayError):
    """A run with this ID already exists. Two runs sharing an ID would mix
    their messages in every table and state key."""


class EmptyFileError(ReplayError):
    """An archive file holds no route changes. RIS writes an updates file every
    five minutes, so an empty one means a damaged file or a collector outage;
    replaying past it would hide a gap."""


class TopicChangedError(ReplayError):
    """The topic's partition count changed during the run. A new partition
    received no MINUTE_END markers, so consumers could never close a minute
    safely; the run stays incomplete."""


class LateChangeError(ReplayError):
    """A change is older than a minute already declared complete. Publishing it
    would break the promise of the MINUTE_END marker."""
