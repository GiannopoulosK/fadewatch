from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from fadewatch.watchlist.constants import DEFAULT_WATCHLIST_FILE


class ReplaySettings(BaseSettings):
    """Replay producer settings, from REPLAY_* environment variables or .env.
    Relative paths are relative to the folder the producer runs in."""

    model_config = SettingsConfigDict(
        env_prefix="REPLAY_", env_file=".env", extra="ignore"
    )

    # Downloaded archive files, under ris/<collector>/<YYYY.MM>/.
    data_dir: Path = Path("data")
    # One folder per run, holding its metadata.json.
    runs_dir: Path = Path("runs")
    # Incident definitions: <name>.yaml.
    incidents_dir: Path = Path("evaluation/incidents")
    # The networks an incident watches when its file names none.
    watchlist_file: Path = DEFAULT_WATCHLIST_FILE
    # Processes that parse archive files at the same time. Publishing stays in
    # file order whatever this is.
    parse_workers: int = Field(default=8, ge=1)
    # Upper limit on prefixes grouped into one message, to keep messages small.
    max_prefixes_per_message: int = Field(default=1000, ge=1)
