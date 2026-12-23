"""A local Spark session for the streaming tests.

Spark 4.0 runs on Java 17 or 21 only. Where neither is installed (CI's
first job, or a machine with a newer Java) the tests are skipped. Run them
in the Spark image instead, as CI's second job does:

    docker compose run --rm --no-deps \\
        -v ./fadewatch:/app/fadewatch -v ./tests:/app/tests \\
        -v ./evaluation:/app/evaluation:ro spark \\
        uv run --no-sync --with pytest==9.2.0 --with pytest-timeout==2.4.0 \\
        pytest -p no:cacheprovider tests/streaming

With FADEWATCH_REQUIRE_SPARK=1 a missing Java fails the tests instead of
skipping them, so a job meant to run them cannot pass by running none.
"""

import os
import re
import shutil
import subprocess  # nosec B404: runs only `java -version`
from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from fadewatch.streaming.session import create_session

SUPPORTED_JAVA = {17, 21}
REQUIRE_SPARK = "FADEWATCH_REQUIRE_SPARK"


def java_major_version() -> int | None:
    java = shutil.which("java")
    if java is None:
        return None
    result = subprocess.run(  # nosec B603: fixed arguments, no shell
        [java, "-version"], capture_output=True, text=True, check=False
    )
    match = re.search(r'version "(\d+)', result.stderr)
    return int(match.group(1)) if match else None


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    version = java_major_version()
    if version not in SUPPORTED_JAVA:
        reason = f"Spark 4.0 needs Java 17 or 21, found {version}"
        if os.environ.get(REQUIRE_SPARK) == "1":
            pytest.fail(reason)
        pytest.skip(reason)
    session = create_session(app_name="tests")
    yield session
    session.stop()
