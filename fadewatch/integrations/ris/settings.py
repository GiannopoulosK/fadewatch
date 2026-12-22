from pydantic import Field, HttpUrl
from pydantic_settings import BaseSettings, SettingsConfigDict


class RisSettings(BaseSettings):
    """RIS archive access settings, read from RIS_* environment variables or .env."""

    model_config = SettingsConfigDict(
        env_prefix="RIS_", env_file=".env", extra="ignore"
    )

    archive_base_url: HttpUrl = HttpUrl("https://data.ris.ripe.net")
    # Names the project, so RIPE NCC can see who is downloading and where to
    # find out more. It holds no personal details.
    user_agent: str = "fadewatch (+https://github.com/GiannopoulosK/fadewatch)"
    # RIS publishes no rate limit. Downloads are large and sequential, so a
    # low rate costs nothing and stays polite.
    max_requests_per_second: float = Field(default=2.0, gt=0)
    timeout_seconds: float = Field(default=60.0, gt=0)
    max_retries: int = Field(default=5, ge=0)
    # First backoff ceiling; it doubles with each retry, up to 60 seconds.
    retry_base_delay_seconds: float = Field(default=1.0, ge=0)
    # Read size when checking a downloaded file.
    chunk_size_bytes: int = Field(default=1 << 20, gt=0)
