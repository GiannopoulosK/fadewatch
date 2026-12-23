class WatchlistError(Exception):
    """The watchlist file is missing or does not describe a valid watchlist."""

    def __init__(self, *, message: str) -> None:
        super().__init__(message)
