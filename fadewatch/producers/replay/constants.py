from concurrent.futures import ProcessPoolExecutor
from functools import partial
from multiprocessing import get_context

# Columns read from archive files, in this order.
MRT_FIELDS = [
    "timestamp",
    "elem_type",
    "peer_ip",
    "peer_asn",
    "prefix",
    "as_path",
    "origin_asns",
]
# Rows the parser hands over at a time.
MRT_BATCH_ROWS = 20_000

# Parsed files waiting to be published, per parsing process. Bounds memory:
# parsing runs ahead of publishing by at most this many files per process.
FILES_AHEAD_PER_WORKER = 2

METADATA_FILE = "metadata.json"
# Raise when the layout of metadata.json changes.
METADATA_VERSION = 1

# Run IDs are <incident>-r<number>, numbered from 1.
RUN_ID_FORMAT = "{incident}-r{number}"
RUN_ID_PATTERN = r"^{incident}-r(\d+)$"

INCIDENT_SUFFIX = ".yaml"

# Left out of the content checksum: they differ between runs of the same data.
RUN_SPECIFIC_FIELDS = {"run_id", "ingest_time"}

# Worker processes start from a clean interpreter, not a fork: forking a
# process that already runs Kafka's network threads can deadlock.
DEFAULT_EXECUTOR = partial(ProcessPoolExecutor, mp_context=get_context("forkserver"))
