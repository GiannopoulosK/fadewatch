"""Compare a replay run's pipeline output with the reference implementation.

    python -m fadewatch.reference.compare --run facebook-2021-r1

Replays the run's archive files with the reference code, reads the run's
rows from silver.prefix_visibility, lists every difference above the
tolerance (earliest first), and checks the answer key where the incident has
one. Exits with 1 if anything differs or fails. Needs Spark (for Delta), so
it runs in the Spark image, with the archive files under REPLAY_DATA_DIR.
"""

import argparse
import logging
import sys

from fadewatch.producers.replay.constants import METADATA_FILE
from fadewatch.producers.replay.errors import HeldOutIncidentError
from fadewatch.producers.replay.schemas import IncidentRole, RunMetadata
from fadewatch.producers.replay.settings import ReplaySettings
from fadewatch.streaming.session import create_session
from fadewatch.streaming.settings import StreamingSettings
from fadewatch.streaming.state.constants import PREFIX_TABLE

from .compare import answer_key, differences, largest_difference
from .constants import ANSWER_KEY_INCIDENT, SHOWN_DIFFERENCES, TOLERANCE
from .errors import MissingInputError
from .pipeline import read_pipeline
from .replay import replay_incident
from .schemas import Check, Difference, ReferenceRun


def main(*, argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Compare a run's pipeline output with the reference."
    )
    parser.add_argument(
        "--run", required=True, help="the run ID, e.g. facebook-2021-r1"
    )
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)

    replay_settings = ReplaySettings()
    streaming_settings = StreamingSettings()
    metadata = _metadata(settings=streaming_settings, run_id=args.run)
    incident = metadata.incident
    if incident.role == IncidentRole.HELD_OUT:
        raise HeldOutIncidentError(
            message=f"{incident.name} is held out; it is not compared before the freeze"
        )

    reference = replay_incident(
        incident=incident,
        data_dir=replay_settings.data_dir,
        workers=replay_settings.parse_workers,
        ip_versions=metadata.ip_versions,
    )
    spark = create_session(app_name="compare", driver_memory="2g")
    try:
        pipeline = read_pipeline(
            spark=spark,
            table_path=str(streaming_settings.lake_dir / PREFIX_TABLE),
            run_id=args.run,
        )
    finally:
        spark.stop()

    found = differences(reference=reference.visibility, pipeline=pipeline)
    checks = _metadata_checks(metadata=metadata, reference=reference)
    if incident.name == ANSWER_KEY_INCIDENT:
        checks += answer_key(reference=reference, pipeline=pipeline)
    _report(
        run_id=args.run,
        reference=reference,
        pipeline_rows=len(pipeline),
        largest=largest_difference(reference=reference.visibility, pipeline=pipeline),
        found=found,
        checks=checks,
    )
    return 0 if not found and all(check.passed for check in checks) else 1


def _metadata(*, settings: StreamingSettings, run_id: str) -> RunMetadata:
    path = settings.runs_dir / run_id / METADATA_FILE
    if not path.is_file():
        raise MissingInputError(message=f"{path} does not exist")
    return RunMetadata.model_validate_json(path.read_text())


def _metadata_checks(*, metadata: RunMetadata, reference: ReferenceRun) -> list[Check]:
    """The producer's own record of the run against the reference's reading of
    the same files."""
    return [
        Check(
            name="Producer's observers",
            expected=str(
                {
                    f"IPv{v}": sorted(peers)
                    for v, peers in sorted(reference.observers.items())
                }
            ),
            got=str(
                {
                    f"IPv{v}": sorted(peers)
                    for v, peers in sorted(metadata.observers.items())
                    if v in metadata.ip_versions
                }
            ),
        ),
        Check(
            name="Producer's watched prefixes and owners",
            expected=str(sorted(reference.owners.items())),
            got=str(sorted(metadata.watched_prefixes.items())),
        ),
        Check(
            name="Producer's route changes",
            expected=f"{reference.changes_read:,}",
            got=f"{metadata.counts.route_changes:,}",
        ),
    ]


def _report(
    *,
    run_id: str,
    reference: ReferenceRun,
    pipeline_rows: int,
    largest: float,
    found: list[Difference],
    checks: list[Check],
) -> None:
    out = sys.stdout
    out.write(f"\nRun {run_id}\n")
    out.write(
        f"  Reference rows: {len(reference.visibility):,} "
        f"({len(reference.owners):,} prefixes x {len(reference.minutes)} minutes)\n"
    )
    out.write(f"  Pipeline rows:  {pipeline_rows:,}\n")
    out.write(f"  Largest difference: {largest}\n")
    out.write(f"  Differences above {TOLERANCE}: {len(found):,}\n")
    for difference in found[:SHOWN_DIFFERENCES]:
        out.write(
            f"    {difference.minute:%H:%M} {difference.prefix}: "
            f"reference {difference.reference}, pipeline {difference.pipeline}\n"
        )
    out.write("\n")
    for check in checks:
        status = "PASS" if check.passed else "FAIL"
        if check.passed and len(check.got) > 60:
            out.write(f"  {status}  {check.name}\n")
        else:
            out.write(
                f"  {status}  {check.name}: expected {check.expected}, got {check.got}\n"
            )
    out.write("\n")


if __name__ == "__main__":
    raise SystemExit(main())
