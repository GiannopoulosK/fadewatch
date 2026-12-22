from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class KafkaSettings(BaseSettings):
    """Where Kafka is and what its topics are called, from KAFKA_* environment
    variables or .env.

    The defaults suit code on this machine talking to the Compose broker.
    Containers in Compose set KAFKA_BOOTSTRAP_SERVERS=kafka:9092, and the Azure
    deployment sets its own values, so no program hard-codes an address or a
    topic name.
    """

    # extra="ignore": .env also holds KAFKA_HOST_PORT, which is for Compose.
    model_config = SettingsConfigDict(
        env_prefix="KAFKA_", env_file=".env", extra="ignore"
    )

    bootstrap_servers: str = Field(default="localhost:9094", min_length=1)
    raw_topic: str = Field(default="bgp.raw.v1", min_length=1)
    dead_letter_topic: str = Field(default="bgp.dead-letter.v1", min_length=1)
    # Names this program in the broker's logs and metrics.
    client_id: str = Field(default="fadewatch", min_length=1)
    # How long the producer waits to fill a batch before sending it. A little
    # waiting makes larger batches, which compress better.
    linger_ms: int = Field(default=50, ge=0)
    # How long to wait for the broker when starting up or finishing.
    timeout_seconds: float = Field(default=30.0, gt=0)
