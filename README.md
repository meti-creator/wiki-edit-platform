# Wikipedia Edit Intelligence Platform

A production-style data platform that captures every Wikipedia edit in real time,
stores it in a lakehouse, and turns it into dashboards and ML predictions.

## Architecture (Phase 1)

Wikipedia EventStreams → Python producer → Redpanda → bronze writer → S3-compatible storage (SeaweedFS)
Invalid events are routed to a dead-letter topic with the failure reason in headers.

## Tech stack

Python 3.12, uv, Docker Compose, Redpanda (Kafka API), SeaweedFS (S3 API), confluent-kafka, boto3

## Run it locally

1. `cp .env.example .env` and fill in your values
2. `docker compose up -d`
3. `docker exec -it redpanda rpk topic create wiki.edits.raw --partitions 3`
4. `docker exec -it redpanda rpk topic create wiki.edits.dlq --partitions 1`
5. `uv run python ingestion/producer.py`
6. `uv run python ingestion/bronze_writer.py`

## Design decisions

- **At-least-once delivery**: offsets are committed only after data is written to storage and DLQ messages are confirmed.
- **Keyed by `wiki:title`**: keeps edits to the same article ordered within one partition.
- **Hive-style partitioning by event time** (`date=/hour=`): enables efficient time-based queries later.
- **Dead-letter queue**: invalid events never crash the pipeline and are never silently dropped.

## Status

- [x] Phase 1: streaming ingestion to bronze
- [ ] Phase 2: batch pageview loader
- [ ] Phase 3: lakehouse and dbt models
- [ ] Phase 4: orchestration
- [ ] Phase 5: dashboards, monitoring, CI
- [ ] Phase 6: data science layer