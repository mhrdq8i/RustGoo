# RustGoo

## Data Pipeline and GraphQL API

A Rust-based data pipeline that ingests data from Oracle DB,
transforms and validates it,
bulk-loads it into ClickHouse,
and exposes a GraphQL API for querying.

### Architecture

- **Source:** Oracle DB
- **Ingest:** Rust Data Fetch Service (oracle crate)
- **Transform:** Normalization/validation layer
- **Sink:** ClickHouse (bulk inserts)
- **API:** GraphQL (Rust + async-graphql)
- **Client:** Consumes the GraphQL API

### ASCII diagram

```diagram
        ┌─────────────────┐
        │   Oracle DB     │
        └───────┬─────────┘
                │ 1. Fetch (Batch / Incremental)
                ▼
     ┌───────────────────────┐
     │  Data Fetch Service   │
     │  (Rust + oracle crate)│
     └─────────┬─────────────┘
               │ 2. Transform & Clean
               ▼
     ┌───────────────────────┐
     │ Transformation Layer  │
     │ (Normalize/Validate)  │
     └─────────┬─────────────┘
               │ 3. Bulk Insert
               ▼
     ┌───────────────────────┐
     │   ClickHouse DB       │
     └─────────┬─────────────┘
               │ 4. Query
               ▼
     ┌────────────────────────┐
     │   GraphQL API Layer    │
     │  (Rust + async-graphql)│
     └─────────┬──────────────┘
               │ 5. Response
               ▼
        ┌─────────────────┐
        │     Client      │
        └─────────────────┘
```

### Goals

- Reliable incremental fetching from Oracle with checkpoints
- Fast bulk writes to ClickHouse
- Strongly-typed transforms with validation
- Query exposure via GraphQL
- Observability (metrics + structured logs)

### Repository layout (planned)

- **crates/common:** Shared types, config, logging, metrics
- **crates/fetcher:** Oracle reader (incremental + pagination)
- **crates/transformer:** Pure transform/validation functions
- **crates/sink:** ClickHouse bulk writer
- **services/pipeline:** Binary wiring fetch → transform → sink
- **services/api:** GraphQL server (async-graphql + axum)
- **db/clickhouse:** DDL/migrations

### Prerequisites

- Rust (stable), cargo
- Docker (for local ClickHouse)
- Oracle client connectivity to your source (network + credentials)
- fish or bash shell

### Configuration

Use environment variables (suggested: a .env file for local dev).

Example variables:

```sh
- ORACLE_DSN: Oracle DSN or EZCONNECT (e.g., //host:1521/service)
- ORACLE_USERNAME: Oracle username
- ORACLE_PASSWORD: Oracle password
- ORACLE_SOURCE_TABLE: Source table (e.g., SALES)
- ORACLE_HWM_COLUMN: High-watermark column (e.g., UPDATED_AT) or use SCN
- CLICKHOUSE_URL: http://localhost:8123
- CLICKHOUSE_DATABASE: target database (default: default)
- CLICKHOUSE_TABLE: target table name
- PIPELINE_BATCH_SIZE: e.g., 10000
- PIPELINE_CHECKPOINT_STORE: file:path/to/checkpoints.sqlite or ch:\_meta.checkpoints
- LOG_LEVEL: info, debug
- API_BIND_ADDR: 0.0.0.0:8080
```

### Secrets handling

Never commit secrets.
Load them into environment variables at runtime.

If you use a secret manager, export them to the environment before running the binaries.

### Local development

#### 1. Start ClickHouse locally (docker-compose)

- Create docker-compose.yml with a clickhouse-server service.
- Ensure port `8123` is exposed for HTTP client access.

Example docker-compose.yml snippet

```yaml
version: "3.8"
services:
  clickhouse:
    image: clickhouse/clickhouse-server:24.5
    restart: unless-stopped
    ports:
      - "8123:8123"
      - "9000:9000"
    environment:
      - CLICKHOUSE_DB=default
    volumes:
      - ./db/clickhouse/init:/docker-entrypoint-initdb.d
```

#### 2. Create ClickHouse tables (DDL)

- Place .sql files under db/clickhouse and ensure they run on boot via the init volume or run them manually.

Example ClickHouse DDL (replace columns as needed)

```sql
CREATE TABLE IF NOT EXISTS default.sales
(
  id UInt64,
  customer_id UInt64,
  amount Decimal(18,2),
  updated_at DateTime,
  ingest_ts DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (updated_at, id);

Optional metadata tables
CREATE TABLE IF NOT EXISTS \_meta.checkpoints
(
  source_table String,
  last_scn UInt64,
  last_updated_at DateTime,
  updated_at DateTime DEFAULT now()
)
ENGINE = MergeTree
ORDER BY source_table;

CREATE TABLE IF NOT EXISTS \_meta.dead_letters
(
  source_table String,
  payload String,
  error String,
  ts DateTime DEFAULT now()
)
ENGINE = MergeTree
ORDER BY ts;
```

#### 3. Configure environment

In fish shell:

```fish
   set -x ORACLE_DSN //host:1521/service
   set -x ORACLE_USERNAME your_user
   set -x ORACLE_PASSWORD {{ORACLE_PASSWORD}}
   set -x CLICKHOUSE_URL http://localhost:8123
   set -x API_BIND_ADDR 0.0.0.0:8080
```

In bash:

```bash
export ORACLE_DSN="//host:1521/service"
export ORACLE_USERNAME="your_user"
export ORACLE_PASSWORD="{{ORACLE_PASSWORD}}"
export CLICKHOUSE_URL="http://localhost:8123"
export API_BIND_ADDR="0.0.0.0:8080"
```

### Incremental fetch strategy

- **High-watermark:** Prefer SCN if accessible; otherwise a reliable `UPDATED_AT` column.
- **Checkpoints:** Store last_scn or `last_updated_at` per source table in a durable store.
- **Batching:** Page by key/range, e.g., 5k–50k rows.
- **Idempotency:** Use ReplacingMergeTree(version=updated_at) or a dedupe step.

### Data flow

- **Fetch:** query Oracle by watermark and page size.
- **Transform:** normalize, coerce types, validate business rules.
- **Sink:** use ClickHouse client with compression for insert_many.
- **Commit:** update checkpoint after successful insert.
- **DLQ:** write invalid rows to \_meta.dead_letters.

### GraphQL API (services/api)

- **Framework:** async-graphql + axum
- Resolvers translate GraphQL filters → ClickHouse SQL
- Expose routes:
  - /graphql (POST)
  - /playground (GET, optional)
  - /healthz
  - /metrics (Prometheus)

```graphQL
Example query
query {
  salesByCustomer(customerId: 42, from: "2025-01-01T00:00:00Z") {
  id
  amount
  updatedAt
  }
}
```

### Observability

- **Structured logs**: via tracing
- **metrics**: metrics-exporter-prometheus
- **Track:** fetch latency, rows fetched/inserted, error counts, lag vs watermark

### Build and run (once code is scaffolded)

```sh
- Pipeline: cargo run -p pipeline
- API: cargo run -p api
```

### Testing

- **Unit tests**: for transforms (pure functions)
- **Integration tests**: for ClickHouse I/O (use a local container)
- **Optional:** contract tests for Oracle queries (run against dev/staging)

### Troubleshooting

- **Connection to Oracle fails:** verify DSN, network access (tnsping or orapki), credentials
- **ClickHouse insert errors:** check table DDL and data types; look at server logs
- **Out-of-order updates:** ensure versioning/merging is configured (ReplacingMergeTree)
- **Memory pressure:** tune batch size and client compression

### Roadmap

- Implement workspace scaffolding
- Add checkpoint store (CH table + SQLite fallback)
- Implement incremental fetcher with SCN support
- Implement bulk sink with retries and DLQ
- Add GraphQL schema and resolvers
- Add metrics and dashboards

### License

GNU Public License V3.0
