APP_NAME = "bronze"

# Where the table and its checkpoint live, under the lake and checkpoint folders.
TABLE = "bronze/raw_messages"
CHECKPOINT = "bronze/raw_messages"
PARTITION_COLUMNS = ["run_id", "event_date"]

# Delta skips a write whose (txnAppId, txnVersion) it has already committed.
# The app ID combines this prefix with the streaming query's ID, which is
# stored in the checkpoint, so a new checkpoint never collides with the
# batch numbers of an old one.
TXN_APP_ID_PREFIX = "bronze-raw-messages"
