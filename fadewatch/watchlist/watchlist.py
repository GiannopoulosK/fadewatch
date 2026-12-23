from pathlib import Path

import yaml
from pydantic import ValidationError

from .errors import WatchlistError
from .schemas import Watchlist


def load_watchlist(*, path: Path) -> Watchlist:
    """Read and check the watchlist file."""
    if not path.is_file():
        raise WatchlistError(message=f"no watchlist file {path}")
    try:
        return Watchlist.model_validate(
            yaml.safe_load(path.read_text(encoding="utf-8"))
        )
    except ValidationError as error:
        raise WatchlistError(
            message=f"{path} is not a valid watchlist: {error}"
        ) from error
