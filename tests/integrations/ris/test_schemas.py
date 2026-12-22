from datetime import UTC, datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from fadewatch.integrations.ris.schemas import RisArchiveFile, RisFileKind

EIGHT_AM = datetime(2021, 10, 4, 8, 0, tzinfo=UTC)


def test_updates_file_name_and_archive_path() -> None:
    file = RisArchiveFile(collector="rrc00", kind=RisFileKind.UPDATES, start=EIGHT_AM)

    assert file.name == "updates.20211004.0800.gz"
    assert file.archive_path == "rrc00/2021.10/updates.20211004.0800.gz"
    assert file.end == EIGHT_AM + timedelta(minutes=5)


def test_snapshot_file_name_and_end() -> None:
    file = RisArchiveFile(collector="rrc00", kind=RisFileKind.SNAPSHOT, start=EIGHT_AM)

    assert file.name == "bview.20211004.0800.gz"
    assert file.end == EIGHT_AM + timedelta(hours=8)


def test_start_is_converted_to_utc() -> None:
    athens = timezone(timedelta(hours=3))
    file = RisArchiveFile(
        collector="rrc00",
        kind=RisFileKind.UPDATES,
        start=datetime(2021, 10, 4, 11, 0, tzinfo=athens),
    )

    assert file.start == EIGHT_AM
    assert file.start.tzinfo == UTC
    assert file.name == "updates.20211004.0800.gz"


def test_naive_start_is_rejected() -> None:
    with pytest.raises(ValidationError, match="timezone"):
        RisArchiveFile(
            collector="rrc00",
            kind=RisFileKind.UPDATES,
            start=datetime(2021, 10, 4, 8, 0),  # deliberately naive
        )


@pytest.mark.parametrize(
    ("kind", "start"),
    [
        (RisFileKind.UPDATES, datetime(2021, 10, 4, 8, 3, tzinfo=UTC)),
        (RisFileKind.UPDATES, datetime(2021, 10, 4, 8, 5, 30, tzinfo=UTC)),
        (RisFileKind.SNAPSHOT, datetime(2021, 10, 4, 9, 0, tzinfo=UTC)),
    ],
)
def test_start_off_the_file_grid_is_rejected(
    kind: RisFileKind, start: datetime
) -> None:
    with pytest.raises(ValidationError, match="boundary"):
        RisArchiveFile(collector="rrc00", kind=kind, start=start)


@pytest.mark.parametrize("collector", ["rrc0", "RRC00", "route-views2", "rrc00/.."])
def test_unknown_collector_name_is_rejected(collector: str) -> None:
    with pytest.raises(ValidationError):
        RisArchiveFile(collector=collector, kind=RisFileKind.UPDATES, start=EIGHT_AM)
