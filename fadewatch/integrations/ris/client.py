import logging
import time
from collections.abc import Iterable
from pathlib import Path
from types import TracebackType
from typing import Self

import httpx

from fadewatch.integrations.http_adapter import HttpAdapter, RateLimiter, RetryPolicy

from .constants import (
    CONTENT_RANGE_PATTERN,
    IDENTITY_ENCODING,
    PARTIAL_SUFFIX,
)
from .errors import (
    RisAccessDeniedError,
    RisCorruptFileError,
    RisFileNotFoundError,
    RisIncompleteDownloadError,
    RisRequestError,
    RisResponseError,
)
from .schemas import DownloadedFile, RisArchiveFile
from .service import RisArchiveService
from .settings import RisSettings

logger = logging.getLogger(__name__)


class RisArchiveClient:
    """Downloads files from the RIS raw data archive (data.ris.ripe.net).

    A file is written under a temporary .part name and gets its final name only
    once it is complete and passes a gzip check, so a file with its final name can
    be trusted. An interrupted download resumes where it stopped, in this run or
    the next. A missing file is an error, never skipped.

    Two layers retry, for different failures: the HTTP adapter retries a request
    that got no usable response (a 5xx, a 429, a network error), and this client
    retries a transfer that stopped early. With 5 retries each, a very unreliable
    file can take up to 36 requests before the download fails.
    """

    def __init__(
        self,
        *,
        settings: RisSettings,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._base_url = str(settings.archive_base_url).rstrip("/")
        self._chunk_size = settings.chunk_size_bytes
        self._retry = RetryPolicy(
            max_retries=settings.max_retries,
            base_delay=settings.retry_base_delay_seconds,
        )
        self._adapter = HttpAdapter(
            client=httpx.Client(
                headers={
                    "User-Agent": settings.user_agent,
                    # Byte ranges must refer to the file as stored, not to a
                    # compressed copy of it.
                    "Accept-Encoding": IDENTITY_ENCODING,
                },
                timeout=settings.timeout_seconds,
                follow_redirects=True,
                transport=transport,
            ),
            limiter=RateLimiter(max_per_second=settings.max_requests_per_second),
            retry=self._retry,
        )

    def url(self, *, file: RisArchiveFile) -> str:
        return f"{self._base_url}/{file.archive_path}"

    def download_all(
        self, *, files: Iterable[RisArchiveFile], data_dir: Path
    ) -> list[DownloadedFile]:
        """Download files one after another, stopping at the first that fails."""
        return [self.download(file=file, data_dir=data_dir) for file in files]

    def download(self, *, file: RisArchiveFile, data_dir: Path) -> DownloadedFile:
        """Download one file into data_dir, unless a complete copy is already there."""
        url = self.url(file=file)
        target = RisArchiveService.local_path(data_dir=data_dir, file=file)
        if target.exists():
            size = target.stat().st_size
            if size == 0:
                # Only a file put there by hand can be empty: downloads are
                # checked before they get their final name.
                raise RisCorruptFileError(
                    message=f"{target} is empty. Delete it and run again to "
                    f"download {url}.",
                    url=url,
                )
            return DownloadedFile(
                file=file, url=url, path=target, size_bytes=size, downloaded=False
            )

        target.parent.mkdir(parents=True, exist_ok=True)
        part = target.with_name(target.name + PARTIAL_SUFFIX)
        self._fetch_with_retries(url=url, part=part)
        try:
            RisArchiveService.verify_gzip(path=part, chunk_size=self._chunk_size)
        except RisCorruptFileError as exc:
            part.unlink(missing_ok=True)
            raise RisCorruptFileError(
                message=f"{exc} Deleted it; run again to download {url} afresh.",
                url=url,
            ) from exc
        part.replace(target)
        size = target.stat().st_size
        logger.info("Downloaded %s (%d bytes)", url, size)
        return DownloadedFile(
            file=file, url=url, path=target, size_bytes=size, downloaded=True
        )

    def _fetch_with_retries(self, *, url: str, part: Path) -> None:
        attempt = 0
        while True:
            try:
                self._fetch(url=url, part=part)
                return
            except RisIncompleteDownloadError as exc:
                if attempt >= self._retry.max_retries:
                    raise RisRequestError(
                        message=f"GET {url} kept arriving incomplete ({exc}). "
                        f"What arrived is kept in {part}; run again to resume.",
                        url=url,
                    ) from exc
                attempt += 1
                wait = self._retry.delay(attempt=attempt)
                logger.warning(
                    "GET %s incomplete (%s); retry %d in %.1fs", url, exc, attempt, wait
                )
                time.sleep(wait)

    def _fetch(self, *, url: str, part: Path) -> None:
        """One attempt to complete the .part file. Raises RisIncompleteDownloadError
        if it could make progress on a later attempt, a RisError if not."""
        have = part.stat().st_size if part.exists() else 0
        headers = {"Range": f"bytes={have}-"} if have else None
        receiving = False
        try:
            with self._adapter.stream(url=url, headers=headers) as response:
                plan = self._plan_transfer(
                    response=response, url=url, part=part, have=have
                )
                if plan is None:
                    return
                mode, total = plan
                receiving = True
                with part.open(mode) as out:
                    # Written as it arrives, so a dropped connection loses
                    # nothing that was received.
                    for chunk in response.iter_bytes():
                        out.write(chunk)
        except httpx.RequestError as exc:
            if receiving:
                raise RisIncompleteDownloadError(
                    message=f"transfer broke off: {exc!r}", url=url
                ) from exc
            raise RisRequestError(
                message=f"GET {url} failed: {exc!r}", url=url
            ) from exc

        size = part.stat().st_size
        if total is not None and size != total:
            raise RisIncompleteDownloadError(
                message=f"have {size} of {total} bytes", url=url
            )

    def _plan_transfer(
        self, *, response: httpx.Response, url: str, part: Path, have: int
    ) -> tuple[str, int | None] | None:
        """How to write a response: the file mode (append to the .part file or
        start it again) and the size the whole file must reach, None when the
        server does not say. None instead means the .part file is already
        complete."""
        status = response.status_code
        encoding = response.headers.get("Content-Encoding", IDENTITY_ENCODING)
        if status in (200, 206) and encoding != IDENTITY_ENCODING:
            # httpx would decompress the body, so the bytes written would not be
            # the file as stored, and byte ranges would point to the wrong place.
            raise RisResponseError(
                message=f"GET {url} came back with Content-Encoding {encoding}",
                url=url,
            )
        if status == 206 and have:
            first, total = self._content_range(response=response, url=url)
            if first != have:
                raise RisResponseError(
                    message=f"GET {url} asked for bytes from {have} "
                    f"but got them from {first}",
                    url=url,
                )
            return "ab", total
        if status == 200:
            # Also the answer to a range request the server chose to ignore:
            # the whole file follows, so start again.
            length = response.headers.get("Content-Length")
            return "wb", int(length) if length else None
        if status == 416 and have:
            _, total = self._content_range(response=response, url=url)
            if total == have:
                # The last run got every byte but stopped before the rename.
                return None
            part.unlink()
            raise RisIncompleteDownloadError(
                message=f"the server cannot resume from byte {have} of {total}; "
                "starting again",
                url=url,
            )
        if status == 404:
            raise RisFileNotFoundError(
                message=f"GET {url} returned 404: the archive has no such file. "
                "Stopping, because a missing file would leave a gap in the replay.",
                url=url,
            )
        if status == 403:
            raise RisAccessDeniedError(message=f"GET {url} returned 403", url=url)
        raise RisRequestError(message=f"GET {url} returned {status}", url=url)

    @staticmethod
    def _content_range(*, response: httpx.Response, url: str) -> tuple[int | None, int]:
        """The first byte sent (None on a 416) and the size of the whole file."""
        value = response.headers.get("Content-Range", "")
        match = CONTENT_RANGE_PATTERN.fullmatch(value)
        if match is None:
            raise RisResponseError(
                message=f"GET {url} returned {response.status_code} "
                f"with an unreadable Content-Range: {value!r}",
                url=url,
            )
        first = int(match[1]) if match[1] is not None else None
        return first, int(match[2])

    def close(self) -> None:
        self._adapter.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()
