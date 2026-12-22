from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Self

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from .constants import (
    COLLECTOR_PATTERN,
    FILE_NAME_TIME_FORMAT,
    FILE_SUFFIX,
    MONTH_FOLDER_FORMAT,
    SNAPSHOT_INTERVAL,
    UPDATES_INTERVAL,
)


class RisFileKind(StrEnum):
    """The two kinds of file in the archive. The value is the file name prefix."""

    # A full table dump ("bview"): every route each observer holds at that time.
    SNAPSHOT = "bview"
    # Every route change (announcement or withdrawal) received in 5 minutes.
    UPDATES = "updates"


class RisArchiveFile(BaseModel):
    """One file in the RIS archive, such as rrc00/2021.10/updates.20211004.0800.gz."""

    model_config = ConfigDict(frozen=True)

    collector: str = Field(pattern=COLLECTOR_PATTERN)
    kind: RisFileKind
    start: AwareDatetime

    @field_validator("start")
    @classmethod
    def _to_utc(cls, value: datetime) -> datetime:
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def _check_start(self) -> Self:
        midnight = self.start.replace(hour=0, minute=0, second=0, microsecond=0)
        if (self.start - midnight) % self.interval:
            raise ValueError(
                f"a {self.kind.value} file starts on a {self.interval} boundary "
                f"in UTC, not at {self.start.isoformat()}"
            )
        return self

    @property
    def interval(self) -> timedelta:
        """The time one file covers."""
        if self.kind is RisFileKind.SNAPSHOT:
            return SNAPSHOT_INTERVAL
        return UPDATES_INTERVAL

    @property
    def name(self) -> str:
        return f"{self.kind.value}.{self.start:{FILE_NAME_TIME_FORMAT}}{FILE_SUFFIX}"

    @property
    def archive_path(self) -> str:
        """The path under the archive's base URL: collector, month, file name."""
        return f"{self.collector}/{self.start:{MONTH_FOLDER_FORMAT}}/{self.name}"

    @property
    def end(self) -> datetime:
        """When the next file of the same kind starts."""
        return self.start + self.interval


class DownloadedFile(BaseModel):
    """A complete, verified archive file on local disk."""

    model_config = ConfigDict(frozen=True)

    file: RisArchiveFile
    url: str
    path: Path
    size_bytes: int = Field(gt=0)
    # False when the file was already on disk from an earlier run.
    downloaded: bool
