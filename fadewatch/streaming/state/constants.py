APP_NAME = "state"

# Where the output table and the checkpoint live, under the lake and
# checkpoint folders. The checkpoint holds the route state.
TABLE = "silver/prefix_visibility"
CHECKPOINT = "state/prefix_visibility"
PARTITION_COLUMNS = ["run_id"]

# Delta skips a write whose (txnAppId, txnVersion) it has already committed;
# the app ID adds the streaming query's ID, as in the bronze job.
TXN_APP_ID_PREFIX = "state-prefix-visibility"

# Watched prefixes are spread over this many buckets, with one state object
# per (run_id, collector, bucket). Changing it would move prefixes to buckets
# whose state does not know them, so saved state records it and a mismatch
# stops the job. It is also the number of Spark state partitions, which a
# checkpoint fixes when it is created.
BUCKETS = 8

# Version of the saved bucket state. Change it with any change to its layout.
STATE_VERSION = 1

# IPv6 prefixes contain a colon. The watchlist comes from the IPv4 snapshot,
# so IPv6 changes are dropped before they are spread over the buckets.
IPV6_SEPARATOR = ":"

# The Spark schemas of the saved state (one JSON document per bucket) and of
# the output rows.
STATE_SCHEMA = "data string"
OUTPUT_SCHEMA = (
    "run_id string, collector string, prefix string, minute timestamp, "
    "observers_with_route int, usable_observers int, visibility double"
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
]
