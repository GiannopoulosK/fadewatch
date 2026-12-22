import httpx

# HTTP statuses that may succeed when retried.
RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
# Failures that may pass on their own. Others, such as a URL without a scheme
# (UnsupportedProtocol) or a proxy refusing the connection, fail the same way
# every time, so they are raised at once.
RETRYABLE_ERRORS: tuple[type[httpx.TransportError], ...] = (
    httpx.TimeoutException,
    httpx.NetworkError,
    httpx.RemoteProtocolError,
)
