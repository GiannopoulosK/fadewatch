import gzip
import random
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from fadewatch.integrations.ris.client import RisArchiveClient
from fadewatch.integrations.ris.errors import (
    RisAccessDeniedError,
    RisCorruptFileError,
    RisFileNotFoundError,
    RisRequestError,
    RisResponseError,
)
from fadewatch.integrations.ris.schemas import RisArchiveFile, RisFileKind
from fadewatch.integrations.ris.settings import RisSettings

Handler = Callable[[httpx.Request], httpx.Response]

FILE = RisArchiveFile(
    collector="rrc00",
    kind=RisFileKind.UPDATES,
    start=datetime(2021, 10, 4, 8, 0, tzinfo=UTC),
)
ARCHIVE_PATH = "/rrc00/2021.10/updates.20211004.0800.gz"
URL = f"https://data.ris.ripe.net{ARCHIVE_PATH}"
# Random bytes barely compress, so the file is about 20 KB: room to cut it short.
BODY = gzip.compress(random.Random(0).randbytes(20_000))


class BrokenStream(httpx.SyncByteStream):
    """Sends some bytes, then fails as a dropped connection does."""

    def __init__(self, *, chunk: bytes) -> None:
        self._chunk = chunk

    def __iter__(self) -> Iterator[bytes]:
        yield self._chunk
        raise httpx.ReadError("connection reset")


def make_client(
    *, handler: Handler, max_retries: int = 2
) -> tuple[RisArchiveClient, list[httpx.Request]]:
    seen: list[httpx.Request] = []

    def recording(request: httpx.Request, /) -> httpx.Response:
        seen.append(request)
        return handler(request)

    settings = RisSettings(
        max_retries=max_retries,
        retry_base_delay_seconds=0,
        max_requests_per_second=1000,
    )
    client = RisArchiveClient(
        settings=settings, transport=httpx.MockTransport(recording)
    )
    return client, seen


def archive(*, files: dict[str, bytes]) -> Handler:
    """A server that holds files by path and answers range requests like RIS."""

    def handler(request: httpx.Request, /) -> httpx.Response:
        body = files.get(request.url.path)
        if body is None:
            return httpx.Response(404)
        range_header = request.headers.get("Range")
        if range_header is None:
            return httpx.Response(200, content=body)
        first = int(range_header.removeprefix("bytes=").removesuffix("-"))
        if first >= len(body):
            return httpx.Response(
                416, headers={"Content-Range": f"bytes */{len(body)}"}
            )
        return httpx.Response(
            206,
            content=body[first:],
            headers={"Content-Range": f"bytes {first}-{len(body) - 1}/{len(body)}"},
        )

    return handler


def then(*handlers: Handler) -> Handler:
    """Use each handler for one request, in order."""
    remaining = list(handlers)

    def handler(request: httpx.Request, /) -> httpx.Response:
        return remaining.pop(0)(request)

    return handler


def target(*, data_dir: Path) -> Path:
    return data_dir / "ris" / ARCHIVE_PATH.lstrip("/")


def part_of(*, data_dir: Path) -> Path:
    path = target(data_dir=data_dir)
    return path.with_name(path.name + ".part")


def test_downloads_a_file_into_the_archive_layout(tmp_path: Path) -> None:
    client, seen = make_client(handler=archive(files={ARCHIVE_PATH: BODY}))

    result = client.download(file=FILE, data_dir=tmp_path)

    assert seen[0].url == URL
    assert seen[0].headers["User-Agent"].startswith("fadewatch")
    assert seen[0].headers["Accept-Encoding"] == "identity"
    assert "Range" not in seen[0].headers
    assert result.path == target(data_dir=tmp_path)
    assert result.path.read_bytes() == BODY
    assert result.size_bytes == len(BODY)
    assert result.url == URL
    assert result.downloaded is True
    assert not part_of(data_dir=tmp_path).exists()


def test_a_file_already_on_disk_is_not_downloaded_again(tmp_path: Path) -> None:
    path = target(data_dir=tmp_path)
    path.parent.mkdir(parents=True)
    path.write_bytes(BODY)
    client, seen = make_client(handler=archive(files={}))

    result = client.download(file=FILE, data_dir=tmp_path)

    assert seen == []
    assert result.downloaded is False
    assert result.size_bytes == len(BODY)


def test_an_empty_file_on_disk_stops_with_a_clear_error(tmp_path: Path) -> None:
    path = target(data_dir=tmp_path)
    path.parent.mkdir(parents=True)
    path.touch()
    client, seen = make_client(handler=archive(files={ARCHIVE_PATH: BODY}))

    with pytest.raises(RisCorruptFileError, match="is empty") as raised:
        client.download(file=FILE, data_dir=tmp_path)
    assert raised.value.url == URL
    assert seen == []
    assert path.exists()  # never deleted without asking


def test_resumes_a_partial_file_from_an_earlier_run(tmp_path: Path) -> None:
    part = part_of(data_dir=tmp_path)
    part.parent.mkdir(parents=True)
    part.write_bytes(BODY[:1000])
    client, seen = make_client(handler=archive(files={ARCHIVE_PATH: BODY}))

    result = client.download(file=FILE, data_dir=tmp_path)

    assert seen[0].headers["Range"] == "bytes=1000-"
    assert result.path.read_bytes() == BODY
    assert not part.exists()


def test_finishes_a_complete_partial_file_without_downloading(tmp_path: Path) -> None:
    part = part_of(data_dir=tmp_path)
    part.parent.mkdir(parents=True)
    part.write_bytes(BODY)
    client, seen = make_client(handler=archive(files={ARCHIVE_PATH: BODY}))

    result = client.download(file=FILE, data_dir=tmp_path)

    assert len(seen) == 1  # answered with 416: nothing left to send
    assert result.path.read_bytes() == BODY
    assert result.downloaded is True


def test_starts_again_when_the_partial_file_is_longer_than_the_file(
    tmp_path: Path,
) -> None:
    part = part_of(data_dir=tmp_path)
    part.parent.mkdir(parents=True)
    part.write_bytes(BODY + b"junk")
    client, seen = make_client(handler=archive(files={ARCHIVE_PATH: BODY}))

    result = client.download(file=FILE, data_dir=tmp_path)

    assert [r.headers.get("Range") for r in seen] == [f"bytes={len(BODY) + 4}-", None]
    assert result.path.read_bytes() == BODY


def test_starts_again_when_the_server_ignores_the_range(tmp_path: Path) -> None:
    part = part_of(data_dir=tmp_path)
    part.parent.mkdir(parents=True)
    part.write_bytes(b"stale bytes")
    client, _ = make_client(handler=lambda request: httpx.Response(200, content=BODY))

    result = client.download(file=FILE, data_dir=tmp_path)

    assert result.path.read_bytes() == BODY


def test_resumes_after_a_response_that_ends_early(tmp_path: Path) -> None:
    short = httpx.Response(
        200, content=BODY[:500], headers={"Content-Length": str(len(BODY))}
    )
    client, seen = make_client(
        handler=then(lambda request: short, archive(files={ARCHIVE_PATH: BODY}))
    )

    result = client.download(file=FILE, data_dir=tmp_path)

    assert seen[1].headers["Range"] == "bytes=500-"
    assert result.path.read_bytes() == BODY


def test_resumes_after_the_connection_drops_mid_file(tmp_path: Path) -> None:
    broken = httpx.Response(
        200,
        stream=BrokenStream(chunk=BODY[:700]),
        headers={"Content-Length": str(len(BODY))},
    )
    client, seen = make_client(
        handler=then(lambda request: broken, archive(files={ARCHIVE_PATH: BODY}))
    )

    result = client.download(file=FILE, data_dir=tmp_path)

    assert seen[1].headers["Range"] == "bytes=700-"
    assert result.path.read_bytes() == BODY


def test_gives_up_on_a_file_that_keeps_arriving_incomplete(tmp_path: Path) -> None:
    def always_short(request: httpx.Request, /) -> httpx.Response:
        return httpx.Response(
            200, content=BODY[:100], headers={"Content-Length": str(len(BODY))}
        )

    client, seen = make_client(handler=always_short, max_retries=2)

    with pytest.raises(RisRequestError, match="incomplete"):
        client.download(file=FILE, data_dir=tmp_path)
    assert len(seen) == 3
    assert not target(data_dir=tmp_path).exists()
    assert part_of(data_dir=tmp_path).exists()  # kept, so the next run resumes


def test_a_missing_file_stops_with_a_clear_error(tmp_path: Path) -> None:
    client, _ = make_client(handler=archive(files={}))

    with pytest.raises(RisFileNotFoundError, match="gap in the replay") as raised:
        client.download(file=FILE, data_dir=tmp_path)
    assert raised.value.url == URL
    assert not target(data_dir=tmp_path).exists()
    assert not part_of(data_dir=tmp_path).exists()


def test_access_denied(tmp_path: Path) -> None:
    client, _ = make_client(handler=lambda request: httpx.Response(403))

    with pytest.raises(RisAccessDeniedError):
        client.download(file=FILE, data_dir=tmp_path)


def test_retries_a_server_error(tmp_path: Path) -> None:
    client, seen = make_client(
        handler=then(
            lambda request: httpx.Response(503),
            archive(files={ARCHIVE_PATH: BODY}),
        )
    )

    result = client.download(file=FILE, data_dir=tmp_path)

    assert len(seen) == 2
    assert result.path.read_bytes() == BODY


def test_server_errors_after_the_last_retry(tmp_path: Path) -> None:
    client, seen = make_client(
        handler=lambda request: httpx.Response(503), max_retries=1
    )

    with pytest.raises(RisRequestError, match="503"):
        client.download(file=FILE, data_dir=tmp_path)
    assert len(seen) == 2


def test_network_failure_before_any_response(tmp_path: Path) -> None:
    def refuse(request: httpx.Request, /) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    client, seen = make_client(handler=refuse, max_retries=1)

    with pytest.raises(RisRequestError, match="failed"):
        client.download(file=FILE, data_dir=tmp_path)
    assert len(seen) == 2


@pytest.mark.parametrize(
    "content",
    [b"<html>maintenance</html>", gzip.compress(b"")],
    ids=["not gzip", "no data"],
)
def test_a_corrupt_or_empty_file_never_gets_its_final_name(
    tmp_path: Path, content: bytes
) -> None:
    client, _ = make_client(handler=archive(files={ARCHIVE_PATH: content}))

    with pytest.raises(RisCorruptFileError, match="afresh") as raised:
        client.download(file=FILE, data_dir=tmp_path)
    assert raised.value.url == URL
    assert not target(data_dir=tmp_path).exists()
    assert not part_of(data_dir=tmp_path).exists()


def test_a_partial_response_for_the_wrong_range_is_refused(tmp_path: Path) -> None:
    part = part_of(data_dir=tmp_path)
    part.parent.mkdir(parents=True)
    part.write_bytes(BODY[:1000])
    wrong = httpx.Response(
        206,
        content=BODY[10:],
        headers={"Content-Range": f"bytes 10-{len(BODY) - 1}/{len(BODY)}"},
    )
    client, _ = make_client(handler=lambda request: wrong)

    with pytest.raises(RisResponseError, match="from 1000"):
        client.download(file=FILE, data_dir=tmp_path)


def test_download_all_stops_at_the_first_missing_file(tmp_path: Path) -> None:
    files = [
        FILE.model_copy(update={"start": datetime(2021, 10, 4, 8, m, tzinfo=UTC)})
        for m in (0, 5, 10)
    ]
    present = {f"/{files[0].archive_path}": BODY, f"/{files[2].archive_path}": BODY}
    client, seen = make_client(handler=archive(files=present))

    with pytest.raises(RisFileNotFoundError):
        client.download_all(files=files, data_dir=tmp_path)
    assert [r.url.path for r in seen] == [
        f"/{files[0].archive_path}",
        f"/{files[1].archive_path}",
    ]


def test_a_response_compressed_in_transit_is_refused(tmp_path: Path) -> None:
    compressed = httpx.Response(
        200, content=gzip.compress(BODY), headers={"Content-Encoding": "gzip"}
    )
    client, _ = make_client(handler=lambda request: compressed)

    with pytest.raises(RisResponseError, match="Content-Encoding"):
        client.download(file=FILE, data_dir=tmp_path)
    assert not target(data_dir=tmp_path).exists()
