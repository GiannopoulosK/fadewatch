class RisError(Exception):
    """Base class for RIS errors. url is the file concerned, when known."""

    def __init__(self, *, message: str, url: str | None = None) -> None:
        super().__init__(message)
        self.url = url


class RisFileNotFoundError(RisError):
    """HTTP 404: the archive has no such file. Never skip it: a missing file would
    leave a gap in the replay that nothing downstream could detect."""


class RisAccessDeniedError(RisError):
    """HTTP 403."""


class RisRequestError(RisError):
    """Any other failure once retries are used up: a 5xx or 429, a network error,
    or a download that kept arriving incomplete."""


class RisIncompleteDownloadError(RisError):
    """A transfer stopped before the whole file arrived. What arrived stays in the
    .part file, and the next attempt asks only for the rest.

    Raised and caught inside RisArchiveClient between attempts. Callers never see
    it: once retries run out, the client raises RisRequestError instead."""


class RisResponseError(RisError):
    """The server answered in a way the client cannot use, such as a partial
    response for a different byte range than the one requested."""


class RisCorruptFileError(RisError):
    """A downloaded file is empty or is not valid gzip. The partial file is deleted,
    so the next run downloads it afresh."""
