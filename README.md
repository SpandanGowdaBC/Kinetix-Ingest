# Kinetix-Ingest ⚡

High-throughput telemetry ingestion service built with Java 21, Spring Boot, Apache Kafka and ClickHouse.

## What it does

Kinetix-Ingest accepts security and telemetry events through Kafka or HTTP, applies a tenant-aware risk strategy, buffers events in memory, and persists batches to ClickHouse for analytical queries.

### Core capabilities

- **Kafka ingestion** with Spring Kafka `@KafkaListener`
- **HTTP ingestion** through `POST /api/v1/ingest/events`
- **Tenant-aware risk analysis** using the Strategy + Factory patterns
- **Thread-safe batch buffering** with size and scheduled flush triggers
- **Failure-aware persistence** that re-queues a batch when ClickHouse insertion fails
- **Native ClickHouse analytics** for tenant risk and ingestion summaries
- **Java 21 CI** with Maven tests on every pull request to `main`

## Architecture

```text
Kafka topic / HTTP API
        |
        v
KafkaTelemetryConsumer
        |
        +--> EventProcessorFactory
        |       +--> StrictTenantRiskStrategy
        |       +--> StandardTenantRiskStrategy
        |       +--> DefaultRiskStrategy
        |
        v
Concurrent event buffer
        |
        v
ClickHouseNativeWriter
        |
        v
kinetix_db.risk_events
        |
        v
Analytics API
```

## Technology

| Layer | Technology |
| --- | --- |
| Runtime | Java 21 |
| Framework | Spring Boot 3.2.3 |
| Streaming | Apache Kafka / Spring Kafka |
| Analytics store | ClickHouse |
| Data access | Spring JDBC / NamedParameterJdbcTemplate |
| Testing | JUnit 5, Mockito |
| Infrastructure | Docker Compose |
| CI | GitHub Actions |

## Event model

Events contain an event ID, tenant ID, event type, source IP, optional payload, calculated risk score, and millisecond timestamp. Missing event IDs and timestamps are generated during processing. Tenant ID and event type are required.

## ClickHouse schema

```sql
CREATE DATABASE IF NOT EXISTS kinetix_db;

CREATE TABLE IF NOT EXISTS kinetix_db.risk_events (
    event_id String,
    tenant_id String,
    event_type String,
    source_ip String,
    risk_score Float64,
    created_timestamp UInt64
) ENGINE = MergeTree()
ORDER BY (tenant_id, created_timestamp);
```

## Running locally

Prerequisites: Java 21 and Docker with Docker Compose.

Start Kafka, ZooKeeper and ClickHouse:

```bash
docker compose up -d
```

Create the ClickHouse table using the DDL above, then start the application:

```bash
./mvnw spring-boot:run
```

The application listens on port `8081`.

## API

### Ingest events

`POST /api/v1/ingest/events`

The HTTP endpoint uses the same validation, risk calculation and buffering pipeline as Kafka ingestion. Accepted events are buffered and persisted in batches.

### Ingestion summary

`GET /v1/analytics/throughput`

Returns ClickHouse-backed totals including total events, events in the last 24 hours, average risk score and active tenants. These values are queried from stored data rather than hard-coded dashboard metrics.

### Threat summary

`GET /v1/analytics/threat-summary`

Returns event-type counts and average risk scores for the last 24 hours.

## Configuration

Key environment variables:

| Variable | Default |
| --- | --- |
| `CLICKHOUSE_HOST` | `localhost` |
| `CLICKHOUSE_PORT` | `8123` |
| `CLICKHOUSE_USER` | `default` |
| `CLICKHOUSE_PASSWORD` | empty |
| `KAFKA_SERVERS` | `localhost:9092` |

Ingestion defaults are configured in `application.yml`: batch size `1000`, flush interval `500 ms`, topic `kinetix.risk.events`.

## Tests

Run:

```bash
./mvnw test
```

The suite covers risk strategies, strategy resolution, Kafka message processing and batching, failed-batch re-queuing, ClickHouse writer behavior, analytical queries, and the in-memory benchmark harness.

> The benchmark is an in-memory micro-benchmark with a mocked JDBC writer. It is useful for comparing application-side processing changes, but it is **not** a claim of end-to-end Kafka/ClickHouse production throughput.

## Reliability behavior

A ClickHouse insert failure is propagated and the drained batch is returned to the in-memory buffer. This prevents the previous false-success behavior where failed writes could be removed from the queue silently.

The buffer remains process-local memory, so this project should be described as a production-style portfolio ingestion service rather than a fully durable production ingestion platform.

## Author

Spandan Gowda B C
