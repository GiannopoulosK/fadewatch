from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class StreamingSettings(BaseSettings):
    """Settings shared by the Spark jobs, from STREAMING_* environment variables
    or .env. Relative paths are relative to the folder the job runs in; the
    Spark image mounts the folders at /lake and /checkpoints."""

    model_config = SettingsConfigDict(
        env_prefix="STREAMING_", env_file=".env", extra="ignore"
    )

    # Delta tables, one folder per layer and table: <lake_dir>/bronze/raw_messages.
    lake_dir: Path = Path("lake")
    # Streaming checkpoints, laid out like the tables.
    checkpoints_dir: Path = Path("checkpoints")
    # Replay runs' metadata.json files, where the state job finds each run's
    # usable observers.
    runs_dir: Path = Path("runs")
    # Kafka messages per micro-batch. Bounds memory and the work a crash repeats.
    max_offsets_per_trigger: int = Field(default=1_000_000, ge=1)
    # Spark tasks per batch when reading Kafka. One partition would otherwise
    # be read by a single task.
    kafka_min_partitions: int = Field(default=8, ge=1)
    # How often a running job looks for new messages.
    trigger_interval_seconds: int = Field(default=10, ge=1)
    driver_memory: str = Field(default="4g", pattern=r"^\d+[mg]$")
