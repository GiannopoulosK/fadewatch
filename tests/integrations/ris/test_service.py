import gzip
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from fadewatch.integrations.ris.errors import RisCorruptFileError
from fadewatch.integrations.ris.schemas import RisArchiveFile, RisFileKind
from fadewatch.integrations.ris.service import RisArchiveService


def utc(*, hour: int, minute: int = 0, day: int = 4, month: int = 10) -> datetime:
    return datetime(2021, month, day, hour, minute, tzinfo=UTC)


@pytest.mark.parametrize(
    ("at", "expected"),
    [
        (utc(hour=8), utc(hour=8)),
        (utc(hour=15, minute=47), utc(hour=8)),
        (utc(hour=7, minute=59), utc(hour=0)),
        (utc(hour=23, minute=59), utc(hour=16)),
    ],
)
def test_snapshot_file_is_the_latest_at_or_before(
    at: datetime, expected: datetime
) -> None:
    file = RisArchiveService.snapshot_file(collector="rrc00", at=at)

    assert file.kind is RisFileKind.SNAPSHOT
    assert file.start == expected


def test_snapshot_file_works_in_utc_whatever_the_input_zone() -> None:
    athens = timezone(timedelta(hours=3))
    at = datetime(2021, 10, 4, 10, 30, tzinfo=athens)  # 07:30 UTC

    file = RisArchiveService.snapshot_file(collector="rrc00", at=at)

    assert file.start == utc(hour=0)


def test_naive_times_are_rejected() -> None:
    naive = datetime(2021, 10, 4, 8, 0)  # deliberately naive

    with pytest.raises(ValueError, match="timezone-aware"):
        RisArchiveService.snapshot_file(collector="rrc00", at=naive)
    with pytest.raises(ValueError, match="timezone-aware"):
        RisArchiveService.update_files(collector="rrc00", start=naive, end=utc(hour=9))


def test_update_files_for_the_facebook_replay_window() -> None:
    files = RisArchiveService.update_files(
        collector="rrc00", start=utc(hour=8), end=utc(hour=17)
    )

    # 9 hours of 5-minute files.
    assert len(files) == 108
    assert files[0].name == "updates.20211004.0800.gz"
    assert files[-1].name == "updates.20211004.1655.gz"
    assert [f.start for f in files] == sorted(f.start for f in files)


def test_update_files_cover_a_window_that_starts_mid_file() -> None:
    files = RisArchiveService.update_files(
        collector="rrc00", start=utc(hour=8, minute=3), end=utc(hour=8, minute=6)
    )

    assert [f.name for f in files] == [
        "updates.20211004.0800.gz",
        "updates.20211004.0805.gz",
    ]


def test_update_files_end_is_exclusive() -> None:
    files = RisArchiveService.update_files(
        collector="rrc00", start=utc(hour=8), end=utc(hour=8, minute=5)
    )

    assert [f.name for f in files] == ["updates.20211004.0800.gz"]


def test_update_files_cross_into_a_new_month_folder() -> None:
    files = RisArchiveService.update_files(
        collector="rrc00",
        start=utc(month=9, day=30, hour=23, minute=55),
        end=utc(month=10, day=1, hour=0, minute=5),
    )

    assert [f.archive_path for f in files] == [
        "rrc00/2021.09/updates.20210930.2355.gz",
        "rrc00/2021.10/updates.20211001.0000.gz",
    ]


def test_update_files_need_start_before_end() -> None:
    with pytest.raises(ValueError, match="not before"):
        RisArchiveService.update_files(
            collector="rrc00", start=utc(hour=9), end=utc(hour=9)
        )


def test_local_path_follows_the_archive_layout() -> None:
    file = RisArchiveFile(
        collector="rrc00", kind=RisFileKind.UPDATES, start=utc(hour=8)
    )

    path = RisArchiveService.local_path(data_dir=Path("data"), file=file)

    assert path == Path("data/ris/rrc00/2021.10/updates.20211004.0800.gz")


def test_verify_gzip_returns_the_uncompressed_size(tmp_path: Path) -> None:
    path = tmp_path / "good.gz"
    path.write_bytes(gzip.compress(b"x" * 5000))

    assert RisArchiveService.verify_gzip(path=path, chunk_size=1024) == 5000


@pytest.mark.parametrize(
    ("name", "content"),
    [
        ("truncated", gzip.compress(b"route changes" * 100)[:-10]),
        ("not gzip", b"<html>not found</html>"),
        ("empty file", b""),
        ("no data inside", gzip.compress(b"")),
    ],
)
def test_verify_gzip_rejects_damaged_or_empty_files(
    tmp_path: Path, name: str, content: bytes
) -> None:
    path = tmp_path / "file.gz"
    path.write_bytes(content)

    with pytest.raises(RisCorruptFileError):
        RisArchiveService.verify_gzip(path=path, chunk_size=1024)
