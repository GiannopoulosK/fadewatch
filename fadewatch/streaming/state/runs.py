from pathlib import Path

from fadewatch.producers.replay.constants import METADATA_FILE
from fadewatch.producers.replay.schemas import RunMetadata
from fadewatch.reference.rules import ip_version
from fadewatch.reference.schemas import IpVersion

from .errors import RunMetadataError


class ReplayRuns:
    """What the state job needs from runs/<run_id>/metadata.json.

    The usable observers come from the size of each peer's full table, and a
    prefix's owner from the network most observers name as its origin; only
    the replay producer sees the whole snapshot, so neither is in bgp.raw.v1.
    Each file is read once per process. Live data (run_id "live") will need
    another source.
    """

    def __init__(self, *, runs_dir: Path) -> None:
        self._runs_dir = runs_dir
        self._known: dict[str, RunMetadata] = {}
        self._watched: dict[str, frozenset[str]] = {}

    def observers(self, *, run_id: str) -> dict[IpVersion, frozenset[str]]:
        """For each address family, the peers with a near-full table, which
        visibility counts. Every family with a watched prefix must have some."""
        metadata = self._metadata(run_id=run_id)
        observers = {
            v: frozenset(peers) for v, peers in metadata.observers.items() if peers
        }
        needed = {ip_version(prefix=prefix) for prefix in metadata.watched_prefixes}
        missing = sorted(v for v in needed | {IpVersion.V4} if not observers.get(v))
        if missing:
            families = ", ".join(f"IPv{v}" for v in missing)
            raise RunMetadataError(
                message=f"run {run_id} lists no usable {families} observers"
            )
        return observers

    def watched(self, *, run_id: str) -> frozenset[str]:
        """The run's watched prefixes, IPv4 and IPv6."""
        if run_id not in self._watched:
            prefixes = self._metadata(run_id=run_id).watched_prefixes
            self._watched[run_id] = frozenset(prefixes)
        return self._watched[run_id]

    def partitions(self, *, run_id: str) -> int:
        """Partitions of the run's topic: each sends its own copy of every
        MINUTE_END marker."""
        return self._metadata(run_id=run_id).partitions

    def owners(self, *, run_id: str) -> dict[str, int]:
        """Each watched prefix and the network (ASN) it belongs to."""
        return dict(self._metadata(run_id=run_id).watched_prefixes)

    def network_names(self, *, run_id: str) -> dict[int, str]:
        """The watched networks' names, by ASN."""
        return dict(self._metadata(run_id=run_id).incident.watched_networks)

    def _metadata(self, *, run_id: str) -> RunMetadata:
        if run_id not in self._known:
            path = self._runs_dir / run_id / METADATA_FILE
            if not path.is_file():
                raise RunMetadataError(message=f"{path} does not exist")
            metadata = RunMetadata.model_validate_json(path.read_text())
            if metadata.run_id != run_id:
                raise RunMetadataError(
                    message=f"{path} belongs to run {metadata.run_id!r}, not {run_id!r}"
                )
            self._known[run_id] = metadata
        return self._known[run_id]
