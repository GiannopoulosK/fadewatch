"""What the replay producer needs from the archive, the parser and Kafka. The
real classes fit these by shape; tests pass small fakes instead."""

from collections.abc import Iterable
from pathlib import Path
from typing import Protocol

from fadewatch.integrations.ris.schemas import DownloadedFile, RisArchiveFile

from .schemas import ParsedSnapshot, ParsedUpdates


class Archive(Protocol):
    def download_all(
        self, *, files: Iterable[RisArchiveFile], data_dir: Path
    ) -> list[DownloadedFile]: ...


class Reader(Protocol):
    def read_snapshot(
        self, *, path: Path, watched_asns: frozenset[int]
    ) -> ParsedSnapshot: ...

    def read_updates(self, *, path: Path, max_prefixes: int) -> ParsedUpdates: ...


class Publisher(Protocol):
    def topic_partitions(self, *, topic: str) -> int: ...

    def publish(
        self, *, topic: str, key: bytes, value: bytes, partition: int | None = None
    ) -> None: ...

    def flush(self) -> None: ...
