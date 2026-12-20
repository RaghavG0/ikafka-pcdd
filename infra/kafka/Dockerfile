# syntax=docker/dockerfile:1.7
# Apache Kafka broker with the Aiven tiered-storage plugin (Apache-2.0)
# and its filesystem backend, used as the "cold" tier in local experiments.
ARG KAFKA_VERSION=4.4.0

FROM alpine:3.22 AS plugin
# Release v1.2.1 archives, pinned by SHA-256 (computed 2026-12-20). The build
# fails if a download does not match.
ADD --checksum=sha256:8dab47726d459b9764796eca4952cfab79b1784ede93265911e423b83c11717a \
    https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/releases/download/v1.2.1/core-1.2.1.tgz /tmp/core.tgz
ADD --checksum=sha256:6c33a1648a144b2cd47c4aec60e2b69bb58791ef22a6b8d8102eb66c404d5b88 \
    https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/releases/download/v1.2.1/filesystem-1.2.1.tgz /tmp/fs.tgz
RUN mkdir -p /opt/tiered-storage/core /opt/tiered-storage/filesystem \
 && tar -xzf /tmp/core.tgz -C /opt/tiered-storage/core --strip-components=1 \
 && tar -xzf /tmp/fs.tgz -C /opt/tiered-storage/filesystem --strip-components=1

FROM apache/kafka:${KAFKA_VERSION}
COPY --from=plugin /opt/tiered-storage /opt/tiered-storage
