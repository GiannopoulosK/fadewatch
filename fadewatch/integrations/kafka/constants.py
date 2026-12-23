# Producer settings that protect the results, so they are not user settings:
# - acks=all: the broker confirms a message only once every in-sync copy has it.
# - idempotence: a retried send cannot create a duplicate or change the order.
# - zstd: routing messages repeat a lot and compress well.
PRODUCER_GUARANTEES: dict[str, str | int | bool] = {
    "acks": "all",
    "enable.idempotence": True,
    "compression.type": "zstd",
}

# When the producer's local queue is full, wait this long for it to drain
# before trying again.
QUEUE_FULL_WAIT_SECONDS = 0.5

# librdkafka's "unassigned partition" (RD_KAFKA_PARTITION_UA): the client's
# partitioner chooses from the message key. confluent-kafka does not export it.
ANY_PARTITION = -1
