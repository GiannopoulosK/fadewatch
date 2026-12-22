# syntax=docker/dockerfile:1.7
#
# Image for the Spark jobs: Python 3.13, Java 21, PySpark, and the Kafka
# connector and Delta Lake JARs built in, so starting a job downloads nothing.
# Build it from the repository root (compose.yaml does this):
#
#   docker compose build spark

FROM eclipse-temurin:21-jre-noble@sha256:24993b031606539deb2743c4623a63285995177fcabbf8f99378a241dddab5f7 AS java
FROM ghcr.io/astral-sh/uv:0.13.12@sha256:9a080616fc96583cc7014041433121eec66b0e00d255a25b4d9ba81397716fbb AS uv

FROM python:3.13-slim-trixie@sha256:608ead88b4be5e5f73e861b3fc7cc07076c9565a907051140a252e4d7be36534

# Spark 4.0 runs on Java 17 or 21. Only the Java runtime is copied in.
ENV JAVA_HOME=/opt/java/openjdk
COPY --from=java /opt/java/openjdk $JAVA_HOME
COPY --from=uv /uv /usr/local/bin/uv

# Python packages, exactly as pinned in uv.lock, without the dev tools.
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project
ENV PATH="/app/.venv/bin:$JAVA_HOME/bin:$PATH" \
    PYSPARK_PYTHON=/app/.venv/bin/python

# JARs that PySpark does not include: the Kafka connector, Delta, and Spark's
# Avro functions (from_avro, to_avro), in the versions Spark 4.0.1 and
# delta-spark 4.0.1 expect. Everything else they need (Kafka's compression
# libraries, the Hadoop client, ANTLR, the Avro library) is already in
# PySpark's own folder.
# Putting them there puts them on Spark's classpath with no configuration.
ARG SPARK_JARS=/app/.venv/lib/python3.13/site-packages/pyspark/jars
ARG MAVEN=https://repo1.maven.org/maven2
ADD --checksum=sha256:a9c5366a61087e7e7ff903c3dc160e80b33d2ea04d365e0795cc4a58befc3a16 \
    $MAVEN/org/apache/spark/spark-sql-kafka-0-10_2.13/4.0.1/spark-sql-kafka-0-10_2.13-4.0.1.jar $SPARK_JARS/
ADD --checksum=sha256:adaf5b803fdffc4d8d95dad73c11d26f991e590d81ce1b31aa429595aa1c4733 \
    $MAVEN/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.0.1/spark-token-provider-kafka-0-10_2.13-4.0.1.jar $SPARK_JARS/
ADD --checksum=sha256:7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9 \
    $MAVEN/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar $SPARK_JARS/
ADD --checksum=sha256:6d3bd18df8410f3e31b031aca582cc109342358a62a2759ebd0c4cdf30d06f8b \
    $MAVEN/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar $SPARK_JARS/
ADD --checksum=sha256:a1e76860b19fe1e6b205a4ea7a9099a2f9575d39bb71d49b3e679b299d0efb91 \
    $MAVEN/io/delta/delta-spark_2.13/4.0.1/delta-spark_2.13-4.0.1.jar $SPARK_JARS/
ADD --checksum=sha256:ecc42c5aaa51c423312d9e4e48aa4a12b34740bf2c37de0e8f279277ec3d12e4 \
    $MAVEN/io/delta/delta-storage/4.0.1/delta-storage-4.0.1.jar $SPARK_JARS/
ADD --checksum=sha256:834207b759159ceb7e367df9c0fe5998bbb547fdcdc5269dfeeba2c6803559b6 \
    $MAVEN/org/apache/spark/spark-avro_2.13/4.0.1/spark-avro_2.13-4.0.1.jar $SPARK_JARS/
RUN chmod 644 $SPARK_JARS/*.jar

# Run as an ordinary user. The default ID 1000 matches the usual first user
# on Linux, so files written to mounted folders belong to you.
ARG UID=1000
RUN useradd --uid $UID --create-home spark
USER spark

COPY contracts ./contracts
COPY fadewatch ./fadewatch
