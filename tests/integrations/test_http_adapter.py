import random
from collections.abc import Callable, Iterator

import httpx
import pytest

from fadewatch.integrations.http_adapter import (
    HttpAdapter,
    RateLimiter,
    RetryPolicy,
)

URL = "https://example.test/file.json"


class FakeClock:
    def __init__(self) -> None:
        self.now = 100.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float, /) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def make_adapter(
    *,
    handler: Callable[[httpx.Request], httpx.Response],
    max_retries: int = 3,
) -> tuple[HttpAdapter, list[float]]:
    sleeps: list[float] = []
    adapter = HttpAdapter(
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        limiter=RateLimiter(max_per_second=1000),
        retry=RetryPolicy(
            max_retries=max_retries, base_delay=1.0, rng=random.Random(0)
        ),
        sleep=sleeps.append,
    )
    return adapter, sleeps


def responses(
    *items: int | httpx.Response,
) -> Callable[[httpx.Request], httpx.Response]:
    remaining = [httpx.Response(i) if isinstance(i, int) else i for i in items]

    def handler(request: httpx.Request, /) -> httpx.Response:
        return remaining.pop(0)

    return handler


def test_rate_limiter_spaces_calls() -> None:
    clock = FakeClock()
    limiter = RateLimiter(max_per_second=4, clock=clock, sleep=clock.sleep)

    for _ in range(3):
        limiter.wait()

    assert clock.sleeps == [pytest.approx(0.25), pytest.approx(0.25)]


def test_rate_limiter_does_not_wait_after_a_pause() -> None:
    clock = FakeClock()
    limiter = RateLimiter(max_per_second=4, clock=clock, sleep=clock.sleep)

    limiter.wait()
    clock.now += 10
    limiter.wait()

    assert clock.sleeps == []


def test_backoff_grows_and_is_capped() -> None:
    policy = RetryPolicy(
        max_retries=10, base_delay=1.0, max_delay=8.0, rng=random.Random(0)
    )

    delays = [policy.delay(attempt=attempt) for attempt in range(1, 8)]

    assert all(0 <= d <= min(2 ** (n - 1), 8) for n, d in enumerate(delays, start=1))


def test_retry_after_takes_precedence_but_is_capped() -> None:
    policy = RetryPolicy(max_retries=3, max_delay=30.0)

    assert policy.delay(attempt=1, retry_after=12) == 12
    assert policy.delay(attempt=1, retry_after=600) == 30


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("5", 5.0),
        ("0", 0.0),
        (None, None),
        ("-1", None),
        ("Wed, 21 Oct 2026 07:28:00 GMT", None),
    ],
)
def test_parse_retry_after(value: str | None, expected: float | None) -> None:
    assert RetryPolicy.parse_retry_after(value=value) == expected


def test_retries_a_server_error_then_succeeds() -> None:
    adapter, sleeps = make_adapter(handler=responses(503, 502, 200))

    response = adapter.get(url=URL)

    assert response.status_code == 200
    assert len(sleeps) == 2


def test_honours_retry_after_on_429() -> None:
    adapter, sleeps = make_adapter(
        handler=responses(httpx.Response(429, headers={"Retry-After": "7"}), 200)
    )

    assert adapter.get(url=URL).status_code == 200
    assert sleeps == [7.0]


def test_returns_the_last_response_when_retries_run_out() -> None:
    adapter, sleeps = make_adapter(handler=responses(503, 503, 503), max_retries=2)

    assert adapter.get(url=URL).status_code == 503
    assert len(sleeps) == 2


@pytest.mark.parametrize("status", [200, 403, 404])
def test_does_not_retry_other_statuses(status: int) -> None:
    adapter, sleeps = make_adapter(handler=responses(status))

    assert adapter.get(url=URL).status_code == status
    assert sleeps == []


def test_retries_network_errors_then_raises() -> None:
    calls: list[int] = []

    def handler(request: httpx.Request, /) -> httpx.Response:
        calls.append(1)
        raise httpx.ConnectTimeout("timed out", request=request)

    adapter, sleeps = make_adapter(handler=handler, max_retries=2)

    with pytest.raises(httpx.ConnectTimeout):
        adapter.get(url=URL)
    assert len(calls) == 3
    assert len(sleeps) == 2


@pytest.mark.parametrize(
    "error",
    [httpx.UnsupportedProtocol, httpx.LocalProtocolError, httpx.ProxyError],
)
def test_does_not_retry_errors_that_would_repeat(
    error: type[httpx.TransportError],
) -> None:
    calls: list[int] = []

    def handler(request: httpx.Request, /) -> httpx.Response:
        calls.append(1)
        raise error("permanent", request=request)

    adapter, sleeps = make_adapter(handler=handler)

    with pytest.raises(error):
        adapter.get(url=URL)
    assert len(calls) == 1
    assert sleeps == []


class ChunkStream(httpx.SyncByteStream):
    """A body that is read only when iterated, as from a real connection."""

    def __init__(self, *, chunks: list[bytes]) -> None:
        self._chunks = chunks

    def __iter__(self) -> Iterator[bytes]:
        yield from self._chunks


def test_stream_retries_then_leaves_the_body_unread() -> None:
    adapter, sleeps = make_adapter(
        handler=responses(
            503, httpx.Response(200, stream=ChunkStream(chunks=[b"a", b"bc"]))
        )
    )

    with adapter.stream(url=URL) as response:
        assert response.status_code == 200
        assert not response.is_stream_consumed
        assert response.read() == b"abc"
    assert len(sleeps) == 1


def test_stream_returns_the_last_response_when_retries_run_out() -> None:
    adapter, sleeps = make_adapter(handler=responses(503, 503), max_retries=1)

    with adapter.stream(url=URL) as response:
        assert response.status_code == 503
    assert len(sleeps) == 1


def test_stream_sends_the_extra_headers() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request, /) -> httpx.Response:
        seen.append(request)
        return httpx.Response(206)

    adapter, _ = make_adapter(handler=handler)

    with adapter.stream(url=URL, headers={"Range": "bytes=10-"}):
        pass
    assert seen[0].headers["Range"] == "bytes=10-"
