from pathlib import Path

from fadewatch.producers.replay.constants import METADATA_FILE
from fadewatch.producers.replay.schemas import RunMetadata

from .errors import ObserversNotFoundError


class RunObservers:
    """The usable observers of each replay run, from runs/<run_id>/metadata.json.

    They come from the size of each peer's full table in the snapshot, which
    only the replay producer sees: bgp.raw.v1 carries only the watched routes.
    Each file is read once per process. Live data (run_id "live") will need
    another source.
    """

    def __init__(self, *, runs_dir: Path) -> None:
        self._runs_dir = runs_dir
        self._known: dict[str, frozenset[str]] = {}

    def for_run(self, *, run_id: str) -> frozenset[str]:
        if run_id not in self._known:
            self._known[run_id] = self._read(run_id=run_id)
        return self._known[run_id]

    def _read(self, *, run_id: str) -> frozenset[str]:
        path = self._runs_dir / run_id / METADATA_FILE
        if not path.is_file():
            raise ObserversNotFoundError(message=f"{path} does not exist")
        metadata = RunMetadata.model_validate_json(path.read_text())
        if metadata.run_id != run_id:
            raise ObserversNotFoundError(
                message=f"{path} belongs to run {metadata.run_id!r}, not {run_id!r}"
            )
        if not metadata.observers:
            raise ObserversNotFoundError(message=f"{path} lists no usable observers")
        return frozenset(metadata.observers)
