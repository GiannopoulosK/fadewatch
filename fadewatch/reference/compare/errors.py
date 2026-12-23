class CompareError(Exception):
    """Base class for comparison errors."""

    def __init__(self, *, message: str) -> None:
        super().__init__(message)


class MissingInputError(CompareError):
    """An archive file or the run's metadata is missing or empty. Comparing
    without it would compare against an incomplete reference."""
