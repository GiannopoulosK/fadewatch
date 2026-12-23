from fadewatch.contracts.schemas import MessageType

APP_NAME = "state"

# Where the tables and the checkpoint live, under the lake and checkpoint
# folders. The checkpoint holds the route state.
PREFIX_TABLE = "silver/prefix_visibility"
NETWORK_TABLE = "gold/network_visibility"
CHECKPOINT = "state/prefix_visibility"
PARTITION_COLUMNS = ["run_id"]

# Rows are written with a Delta MERGE on these keys, so writing a minute
# again (a repeated batch, or a replay after a new checkpoint) replaces its
# rows instead of adding a second copy.
PREFIX_KEY = ["run_id", "collector", "prefix", "minute"]
NETWORK_KEY = ["run_id", "collector", "asn", "minute"]

# Watched prefixes are spread over this many buckets, with one state object
# per (run_id, collector, bucket). Changing it would move prefixes to buckets
# whose state does not know them, so saved state records it and a mismatch
# stops the job. It is also the number of Spark state partitions, which a
# checkpoint fixes when it is created.
BUCKETS = 8

# Version of the saved bucket state. Change it with any change to its layout.
# 2: order checked per Kafka partition; rows wait for every partition's marker.
STATE_VERSION = 2

# The message types that reach a bucket. PEER_STATE is dropped before.
BUCKET_TYPES = frozenset(
    {MessageType.SNAPSHOT, MessageType.UPDATE, MessageType.MINUTE_END}
)

# IPv6 prefixes contain a colon. The watchlist comes from the IPv4 snapshot,
# so IPv6 changes are dropped before they are spread over the buckets.
IPV6_SEPARATOR = ":"

# The Spark schemas of the saved state (one JSON document per bucket) and of
# the bucket function's output rows.
STATE_SCHEMA = "data string"
OUTPUT_SCHEMA = (
    "run_id string, collector string, prefix string, minute timestamp, "
    "observers_with_route int, usable_observers int, visibility double"
)
# silver.prefix_visibility: the output rows with the network that owns the
# prefix.
PREFIX_TABLE_SCHEMA = (
    "run_id string, collector string, prefix string, asn long, minute timestamp, "
    "observers_with_route int, usable_observers int, visibility double"
)
# gold.network_visibility: one row per watched network and minute. Plain
# facts only; deciding what counts as lost is the detector's job.
NETWORK_TABLE_SCHEMA = (
    "run_id string, collector string, asn long, network string, minute timestamp, "
    "prefixes int, prefixes_with_no_route int, mean_visibility double, "
    "min_visibility double, usable_observers int"
)
# The columns the bucket function receives, in this order.
BUCKET_COLUMNS = [
    "run_id",
    "collector",
    "bucket",
    "message_type",
    "sequence",
    "event_time",
    "peer_ip",
    "prefix",
    "kind",
    "kafka_partition",
]
