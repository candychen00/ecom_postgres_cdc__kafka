# E-commerce Postgres CDC → Kafka → BigQuery

A change data capture (CDC) pipeline that streams every change to an e-commerce `users` table in PostgreSQL through Kafka and into BigQuery, where the current state of the table is rebuilt.

## 1. Introduction

### Purpose

Analytics teams often need an up-to-date copy of an operational database without running heavy queries against it. This project shows how to do that with log-based CDC:

- **No polling of the source database.** Debezium reads Postgres' write-ahead log (WAL), so every `INSERT`, `UPDATE` and `DELETE` is captured as an event.
- **A full audit trail.** Every raw change event is stored in BigQuery, so history is never lost.
- **A clean, query-ready table.** The consumer replays the events into a "silver" table that mirrors the current state of the source, with soft deletes (`deleted_at`) instead of hard deletes.

### What it does

| Component | Role |
|---|---|
| **PostgreSQL 16** | Source database holding the `users` table (`wal_level=logical`). |
| **Debezium Connect 2.7** | Reads the WAL through the `dbz_pub` publication and publishes change events to the Kafka topic `pg.public.users`. |
| **Kafka (3 brokers, KRaft mode)** | Stores the change events: 3 partitions, replication factor 3, `min.insync.replicas=2`. |
| **Python consumer** ([src/kfk/consumer.py](src/kfk/consumer.py)) | Reads events in batches, writes them to BigQuery and rebuilds the silver table. Failed messages go to a dead letter queue (DLQ) topic. |
| **BigQuery** | Destination: the `users_raw` (bronze) and `users_silver` tables in the `kafka_users` dataset. |
| **pgAdmin / Kafka UI** | Web UIs for checking Postgres and Kafka during development. |

### Project layout

```
src/
├── api/get_data.py            # HTTP helper that fetches fake user data from API_URL
├── pgdb/                      # Postgres layer (SQLAlchemy)
│   ├── connection.py          # Engine (localhost:5435)
│   ├── metadata.py, table.py  # Shared MetaData + `users` table definition
│   └── crud/                  # create / read / update / delete helpers
└── kfk/                       # Kafka + BigQuery layer
    ├── initialize.py          # Creates table, publication and Debezium connector
    ├── consumer.py            # Kafka → BigQuery consumer
    ├── cdc_actions.py         # Script that generates insert/update/delete changes
    ├── bq/bq_client.py        # BigQuery client from a service account key
    └── helper_fn/             # Message (de)serialization, timestamp conversion, silver-table restore
tests/
├── pgdb/                      # CRUD tests against Postgres
└── kfk/
    ├── helper_fn/             # Unit tests
    └── integration/           # End-to-end Postgres → Kafka → BigQuery tests
```

## 2. Data pipeline flow

```mermaid
flowchart LR
    A[Fake user API] -->|cdc_actions.py| B[(Postgres<br/>users)]
    B -->|WAL / pgoutput<br/>publication dbz_pub| C[Debezium<br/>Connect]
    C -->|topic pg.public.users| D[[Kafka cluster<br/>3 brokers]]
    D --> E[Python consumer]
    E -->|load raw events| F[(BigQuery<br/>users_raw)]
    E -->|restore state| G[(BigQuery<br/>users_silver)]
    E -.->|failed after 3 retries| H[[pg.public.users_dlq]]
```

### Step by step

1. **A change happens in Postgres.** Rows in `users` are inserted, updated or deleted (by the app, by [cdc_actions.py](src/kfk/cdc_actions.py), or by the tests). The table uses `REPLICA IDENTITY FULL`, so update and delete events carry the full "before" row.
2. **Debezium captures it.** The `pg-cdc-v2` connector reads the change from the WAL and publishes a JSON event to `pg.public.users`. The message key is the `user_id`, so all changes to one user land in the same partition, in order.
3. **The consumer polls Kafka.** For each message it extracts the topic, partition, offset, operation (`op`), `user_id` and event time (`ts_ms`, converted to Taipei time), and adds a row to an in-memory batch.
4. **Batches are flushed** when the batch reaches 5 messages or 20 seconds pass with data waiting. A flush:
   1. Loads the batch into **`users_raw`**, one row per event with the full payload as JSON (bronze layer).
   2. Rebuilds **`users_silver`** (silver layer):
      - `r` (snapshot read) / `c` (create): appends the new row.
      - `d` (delete): loads deleted IDs into `users_staging_del`, then a `MERGE` sets `deleted_at` (soft delete).
      - `u` (update): loads the new values into `users_staging_upd`, then a `MERGE` updates the matching row.
   3. Commits the Kafka offsets manually. Offsets are committed only after BigQuery has the data, so delivery is at-least-once.
5. **Error handling.** A message that cannot be processed is sent to `pg.public.users_dlq`, with its original topic, partition, offset, timestamp, key and operation in the message headers.
6. **Graceful shutdown.** On `SIGINT` / `SIGTERM` the consumer stops polling, flushes what is left in the batch, commits and closes.

Debezium converts Postgres types on the way. The helpers in [msg_ts_convert.py](src/kfk/helper_fn/msg_ts_convert.py) convert them back:

| Postgres type | Debezium encoding | Converted with |
|---|---|---|
| `DATE` | days since 1970-01-01 | `days_to_date` |
| `TIMESTAMP` | microseconds since epoch | `micros_to_datetime` |
| event time `ts_ms` | milliseconds since epoch (UTC) | `epoch_ms_to_taipei_datetime` |

#### Debezium operation types

| op | Operation | Meaning |
|----|-----------|---------|
| `c` | Create | A new row was inserted (INSERT) |
| `u` | Update | An existing row was updated (UPDATE) |
| `d` | Delete | An existing row was deleted (DELETE) |
| `r` | Read | An existing row was read during the initial snapshot |
| `t` | Truncate | A table was truncated (TRUNCATE) |

### BigQuery tables

Every table name takes the `BQ_TABLE_SUFFIX` environment variable as a suffix. With `BQ_TABLE_SUFFIX=_it`, tests write to `users_raw_it`, `users_silver_it`, and so on, and production data is not touched.

| Table | Contents |
|---|---|
| `users_raw` | One row per Kafka message: `msg_topic`, `msg_partition`, `msg_offset`, `created_at`, `operation`, `user_id`, `payload` |
| `users_silver` | Current state of each user: `user_id`, `name`, `email`, `gender`, `birth_date`, `joined_at`, `membership`, `created_at`, `deleted_at` |
| `users_staging_del` / `users_staging_upd` | Temporary staging tables for the `MERGE` statements, replaced on every flush |

## 3. Tests

Tests use `pytest`. The configuration is in [pyproject.toml](pyproject.toml).

| Suite | Type | Needs | What it checks |
|---|---|---|---|
| [tests/kfk/helper_fn/test_msg_de_serialize.py](tests/kfk/helper_fn/test_msg_de_serialize.py) | Unit | Nothing | JSON ↔ bytes encoding and decoding: round trips, non-ASCII text, invalid JSON or UTF-8, `None` (Kafka tombstone) messages. |
| [tests/kfk/helper_fn/test_msg_ts_convert.py](tests/kfk/helper_fn/test_msg_ts_convert.py) | Unit | Nothing | Conversion of Debezium dates and timestamps: epoch edges, negative values, leap days, microsecond precision, UTC → Taipei time zone. |
| [tests/pgdb/test_crud.py](tests/pgdb/test_crud.py) | Integration | Postgres | Insert (single and multiple rows), update only matching rows, delete only matching rows or nothing, select all / filtered / random. Uses a temporary `test_user_crud` table that is created and dropped for each test ([conftest.py](tests/pgdb/conftest.py)), so the real `users` table is never touched. |
| [tests/kfk/integration/test_kafka_to_bq.py](tests/kfk/integration/test_kafka_to_bq.py) | End-to-end | Full stack, running consumer, BigQuery | Writes to Postgres, then polls `users_silver_it` until the change appears (up to 120 s): **insert** creates a row with correct types and `deleted_at = NULL`; **delete** sets `deleted_at`; **update** changes `name`, `email` and `membership`. |

Running the tests:

```bash
# Unit tests only (no services needed)
uv run pytest tests/kfk/helper_fn -v

# Postgres CRUD tests (Postgres container must be running)
uv run pytest tests/pgdb -v

# End-to-end tests: start the consumer against the *_it tables first
BQ_TABLE_SUFFIX="_it" uv run python -m src.kfk.consumer        # terminal 1
BQ_TABLE_SUFFIX="_it" uv run pytest tests/kfk/integration -v -s # terminal 2

# A single test
BQ_TABLE_SUFFIX="_it" uv run pytest tests/kfk/integration/test_kafka_to_bq.py::test_delete_data_from_table -v -s
```

`-v` shows each test name. `-s` shows `print` output.

## 4. CI flow

The workflow is defined in [.github/workflows/ci.yml](.github/workflows/ci.yml). It runs on every push to `main`, and it can also be started by hand (`workflow_dispatch`). It is a single `integration-test` job on `ubuntu-latest` with a 30-minute timeout.

```mermaid
flowchart TD
    A[Checkout + set up uv] --> B[uv sync --locked]
    B --> C[Write GCP key from secret]
    C --> D[docker compose up -d]
    D --> E[Wait for Postgres<br/>pg_isready]
    E --> F[Wait for Kafka Connect<br/>:8083]
    F --> G[Run initialize.py<br/>assert connector RUNNING]
    G --> H[Create topic pg.public.users]
    H --> I[Start consumer in background<br/>wait for 'start listening']
    I --> J[pytest tests/pgdb]
    J --> K[pytest tests/kfk]
    K --> L[Print consumer logs<br/>docker logs on failure]
    L --> M[Tear down: stop consumer,<br/>docker compose down -v, delete key]
```

Notes:

- **The CDC topic is created in advance.** The `users` table starts empty, so Debezium has not created `pg.public.users` yet. Without the topic, librdkafka would wait up to 5 minutes before checking again, so CI creates it (3 partitions, replication factor 3) before the consumer starts.
- **Isolated resources.** CI sets `BQ_TABLE_SUFFIX=_it` and `KAFKA_GROUP_ID=consumer_ci`, so it writes only to test tables and uses its own consumer group.
- **Cleanup always runs.** The teardown steps use `if: always()`. Containers and volumes are removed, and the GCP key file is deleted.

Repository secrets needed:

| Secret | Description |
|---|---|
| `PG_USERNAME` | Postgres user |
| `PG_PASSWORD` | Postgres password |
| `PG_DB_NAME` | Postgres database name |
| `GCP_SA_KEY` | Full JSON of a GCP service account key with BigQuery read/write access to the `kafka_users` dataset |

## 5. Setup

### Prerequisites

- Docker and Docker Compose
- Python 3.12 and [uv](https://docs.astral.sh/uv/)
- A GCP project with BigQuery and a `kafka_users` dataset, plus a service account JSON key that can create tables, load data and run queries in it.
  The project ID `faker-ecom-project` is hard-coded in [consumer.py](src/kfk/consumer.py) and [test_kafka_to_bq.py](tests/kfk/integration/test_kafka_to_bq.py). Change it there to use your own project.

### 1. Install dependencies

```bash
uv sync
```

### 2. Create a `.env` file in the project root

```dotenv
# Postgres (also used by docker-compose)
PG_USERNAME=user
PG_PASSWORD=password
PG_DB_NAME=pg_db

# BigQuery
PATH_TO_GCP_KEY=/absolute/path/to/gcp-key.json

# Fake user API used by cdc_actions.py
API_URL=https://your-fake-user-api/endpoint

# Optional
# KAFKA_TOPIC=pg.public.users     # default
# KAFKA_GROUP_ID=consumer_main    # default
# BQ_TABLE_SUFFIX=                # set to _it for tests
```

### 3. Start the services

```bash
docker compose up -d
```

| Service | URL / port |
|---|---|
| Kafka brokers | `localhost:9092`, `localhost:9094`, `localhost:9096` |
| Postgres | `localhost:5435` |
| Debezium Connect REST API | http://localhost:8083 |
| Kafka UI | http://localhost:8080 |
| pgAdmin | http://localhost:5050 (login `admin@example.com` / `admin123`) |

### 4. Initialize the table, publication and connector

```bash
uv run python -m src.kfk.initialize
```

This script:

- creates the `users` table;
- sets `REPLICA IDENTITY FULL` and creates the `dbz_pub` publication;
- creates or updates the Debezium connector `pg-cdc-v2` and prints its status.

It should print:

```
connector status: RUNNING
task 0 status: RUNNING
```

> `CREATE PUBLICATION` fails if the publication already exists. To run the script again on the same database, drop the publication first or start from fresh volumes (`docker compose down -v`).

### 5. (Optional) Connect pgAdmin to Postgres

Open http://localhost:5050 and add a server:

- **General → Name:** any name
- **Connection → Host name/address:** `postgres`
- **Connection → Port:** `5432` (the port inside the Docker network)
- **Connection → Maintenance database:** value of `PG_DB_NAME`
- **Connection → Username / Password:** values of `PG_USERNAME` / `PG_PASSWORD`

### 6. Start the consumer

```bash
# Production tables
uv run python -m src.kfk.consumer

# Integration-test tables (*_it)
BQ_TABLE_SUFFIX="_it" uv run python -m src.kfk.consumer
```

Stop it with `Ctrl+C`. It flushes the remaining batch and commits before it exits.

### 7. Generate changes

Insert, update or delete rows in `users` (with pgAdmin, the CRUD helpers in [src/pgdb/crud/](src/pgdb/crud/), or [cdc_actions.py](src/kfk/cdc_actions.py)). Then check:

- Kafka UI: new messages on the `pg.public.users` topic.
- BigQuery: new rows in `users_raw` and the updated state in `users_silver`.

### Tear down

```bash
docker compose down        # stop containers, keep data
docker compose down -v     # stop containers and delete all volumes
```
