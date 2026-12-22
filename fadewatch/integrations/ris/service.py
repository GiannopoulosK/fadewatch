import gzip
import zlib
from datetime import UTC, datetime, timedelta
from pathlib import Path

from .constants import (
    LOCAL_FOLDER,
    SNAPSHOT_INTERVAL,
    UPDATES_INTERVAL,
)
from .errors import RisCorruptFileError
from .schemas import RisArchiveFile, RisFileKind


class RisArchiveService:
    """Knowledge about the RIS archive that goes beyond fetching files: which files
    cover a time window, where they live on disk, and whether one is intact."""

    @staticmethod
    def snapshot_file(*, collector: str, at: datetime) -> RisArchiveFile:
        """The latest snapshot taken at or before `at`."""
        at = RisArchiveService._utc(value=at, name="at")
        start = RisArchiveService._floor(value=at, interval=SNAPSHOT_INTERVAL)
        return RisArchiveFile(
            collector=collector, kind=RisFileKind.SNAPSHOT, start=start
        )

    @staticmethod
    def update_files(
        *, collector: str, start: datetime, end: datetime
    ) -> list[RisArchiveFile]:
        """Every updates file with changes in [start, end), in time order.

        The first file starts at or before `start`, so it can hold changes from
        before `start`; the caller filters by time if that matters.
        """
        start = RisArchiveService._utc(value=start, name="start")
        end = RisArchiveService._utc(value=end, name="end")
        if start >= end:
            raise ValueError(
                f"start {start.isoformat()} is not before end {end.isoformat()}"
            )
        current = RisArchiveService._floor(value=start, interval=UPDATES_INTERVAL)
        files = []
        while current < end:
            files.append(
                RisArchiveFile(
                    collector=collector, kind=RisFileKind.UPDATES, start=current
                )
            )
            current += UPDATES_INTERVAL
        return files

    @staticmethod
    def local_path(*, data_dir: Path, file: RisArchiveFile) -> Path:
        """Where a file is kept: the archive's own layout under data_dir/ris, so
        the path alone says which collector and time a file is for."""
        return data_dir / LOCAL_FOLDER / file.archive_path

    @staticmethod
    def verify_gzip(*, path: Path, chunk_size: int) -> int:
        """Decompress the whole file and return its uncompressed size.

        gzip stores a checksum and the length at the end of the file, so reading to
        the end catches both truncation and damage. Raises RisCorruptFileError for
        a file that fails, or that holds no data at all.
        """
        size = 0
        try:
            with gzip.open(path, "rb") as stream:
                while chunk := stream.read(chunk_size):
                    size += len(chunk)
        except (OSError, EOFError, zlib.error) as exc:
            # gzip.BadGzipFile is an OSError; a truncated file raises EOFError.
            raise RisCorruptFileError(
                message=f"{path} is not a valid gzip file: {exc}"
            ) from exc
        if size == 0:
            raise RisCorruptFileError(message=f"{path} holds no data")
        return size

    @staticmethod
    def _floor(*, value: datetime, interval: timedelta) -> datetime:
        """Round down to the file grid: the last multiple of interval since
        midnight UTC. The archive's intervals all divide a day evenly."""
        midnight = value.replace(hour=0, minute=0, second=0, microsecond=0)
        return value - (value - midnight) % interval

    @staticmethod
    def _utc(*, value: datetime, name: str) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{name} must be timezone-aware, got {value.isoformat()}")
        return value.astimezone(UTC)
