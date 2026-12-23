class StateJobError(Exception):
    """Base class for state job errors."""

    def __init__(self, *, message: str) -> None:
        super().__init__(message)


class OutOfOrderError(StateJobError):
    """A message arrived with a smaller sequence number than one already
    applied to the same bucket. Applying it would break the original order,
    and with it the visibility of every later minute."""


class StateLayoutError(StateJobError):
    """Saved state has another version or bucket count than this code. Reading
    it anyway would silently lose or misplace routes."""


class ObserversNotFoundError(StateJobError):
    """The usable observers of a run are not known, so its visibility cannot
    be calculated."""
