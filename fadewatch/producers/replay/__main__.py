"""Command line for the replay producer.

    python -m fadewatch.producers.replay --incident facebook-2021 --speed max

Each run gets a new ID (facebook-2021-r1, -r2, ...) unless --run-id is given.
Kafka is found through KAFKA_* settings, folders through REPLAY_* settings.
"""

import argparse
import logging

from fadewatch.integrations.kafka.client import KafkaPublisher
from fadewatch.integrations.kafka.errors import KafkaIntegrationError
from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.integrations.ris.client import RisArchiveClient
from fadewatch.integrations.ris.settings import RisSettings
from fadewatch.watchlist.errors import WatchlistError

from .errors import ReplayError
from .producer import ReplayProducer
from .runs import load_incident, next_run_id
from .settings import ReplaySettings


def parse_speed(value: str, /) -> float | None:
    # Positional: argparse calls type converters positionally.
    if value == "max":
        return None
    speed = float(value)
    if speed <= 0:
        raise argparse.ArgumentTypeError("speed must be 'max' or a positive number")
    return speed


def main(*, argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Replay an incident from the RIS archive into Kafka."
    )
    parser.add_argument(
        "--incident", required=True, help="name in evaluation/incidents"
    )
    parser.add_argument(
        "--speed",
        type=parse_speed,
        default=None,
        help="'max' (default), or how many times faster than real time",
    )
    parser.add_argument("--run-id", help="default: <incident>-r<next number>")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )

    try:
        settings = ReplaySettings()
        incident = load_incident(
            incidents_dir=settings.incidents_dir,
            name=args.incident,
            watchlist_file=settings.watchlist_file,
        )
        run_id = args.run_id or next_run_id(
            runs_dir=settings.runs_dir, incident=incident.name
        )
        kafka = KafkaSettings()
        with (
            RisArchiveClient(settings=RisSettings()) as archive,
            KafkaPublisher(settings=kafka) as publisher,
        ):
            metadata = ReplayProducer(
                settings=settings, kafka=kafka, archive=archive, publisher=publisher
            ).run(incident=incident, run_id=run_id, speed=args.speed)
    except (ReplayError, KafkaIntegrationError, WatchlistError) as error:
        # Expected failures (a reused run ID, a missing topic, an empty
        # archive file...): the message says it all, a traceback adds noise.
        # A run stopped after it started stays "running" in its metadata.json.
        logging.error("%s", error)
        return 1

    counts = metadata.counts
    print(
        f"{run_id}: {counts.messages:,} messages to {metadata.topic} "
        f"({counts.snapshot_messages:,} snapshot, {counts.update_messages:,} "
        f"update, {counts.minute_end_messages:,} minute end, each to "
        f"{metadata.partitions} partitions); "
        f"{counts.route_changes:,} route changes; content {metadata.content_sha256}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
