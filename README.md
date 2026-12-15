# E-commerce Postgres CDC → Kafka → BigQuery

A change data capture (CDC) pipeline that streams every change to an e-commerce `users` table in PostgreSQL through Kafka and into BigQuery, where a silver table mirrors the Postgres transactional table.

<br>

## 1. Introduction

### Purpose

Analytics teams often need an up-to-date copy of an operational database without running heavy queries against it. This project shows how to do that with log-based CDC:

- **No polling of the source database.** Debezium reads Postgres' write-ahead log (WAL), so every `INSERT`, `UPDATE` and `DELETE` is captured as an event.
- **A full audit trail.** Every raw change event is stored in BigQuery, so history is never lost.
- **A clean, query-ready table.** The consumer replays the events into a "silver" table that mirrors the current state of the source, with soft deletes (`deleted_at`) instead of hard deletes.

### Infrastructure

| Component | Role |
|---|---|
| **PostgreSQL 16** | Source database holding the `users` table. |
| **Debezium Connect 2.7** | Reads the WAL through the `dbz_pub` publication and publishes change events to the Kafka topic `pg.public.users`. |
| **Kafka (3 brokers, KRaft mode)** | Stores the change events: 3 partitions, replication factor 3, `min.insync.replicas=2`. |
| **Python consumer** ([src/kfk/consumer.py](src/kfk/consumer.py)) | Reads events in batches, writes them to BigQuery and applies each change to the 'silver' table, so it mirrors the postgres transactional table. Failed messages go to a dead letter queue (DLQ) topic. |
| **BigQuery** | Destination: the `users_raw` (bronze) and `users_silver` tables in the `kafka_users` dataset. |
| **pgAdmin / Kafka UI** | Web UIs for checking Postgres and Kafka during development. |

### Project layout

```
src/
├── api/get_data.py            # HTTP helper that fetches fake user data from api
├── pgdb/                      # Postgres layer (SQLAlchemy)
│   ├── connection.py               # Engine
│   ├── metadata.py                 # Shared MetaData
│   ├── table.py                    # `users` table definition
│   └── crud/                       # create / read / update / delete helpers
└── kfk/                       # Kafka + BigQuery layer
    ├── initialize.py               # Creates table, publication and Debezium connector
    ├── consumer.py                 # Kafka → BigQuery consumer
    ├── bq/bq_client.py             # BigQuery client from a service account key
    └── helper_fn/                  # Message (de)serialization, timestamp conversion, silver-table restore
tests/
├── pgdb/                      # pytests against Postgres CRUD
└── kfk/                       # pytests against Kafka
    ├── helper_fn/                  # Unit tests
    └── integration/                # End-to-end Postgres → Kafka → BigQuery tests
```

<br>

## 2. Data pipeline flow

```mermaid
flowchart LR
    A[User API] --> B[(Postgres<br/>'users' table)]
    B --> C[Debezium<br/>Connect]
    C -->|cdc events<br>`insert`<br>`update`<br>`delete`| D[[Kafka topic<br/>'pg.public.users']]
    D --> E[Python<br>consumer]
    E -->|load raw cdc events| F[(BigQuery table<br/>'users_raw')]
    E -->|restore 'users' table| G[(BigQuery table<br/>'users_silver')]
    E -.->|failed after 3 retries| H[[topic<br>'pg.public.users_dlq']]
```

### Step by step

1. **A change happens in Postgres.** Rows in `users` are inserted, updated or deleted.
2. **Debezium captures the change.** The `pg-cdc-v2` connector reads the change from the WAL and publishes a JSON event to Kafka topic `pg.public.users`. The message key is the `user_id`, so all changes to one user land in the same partition, in order.
3. **The consumer polls Kafka.** For each message it extracts the topic, partition, offset, cdc operation, user_id and event time, and adds a row to an in-memory batch.
4. **Batches are flushed** when the batch reaches **5 messages** or **20 seconds pass with data waiting**. A flush:
   1. Loads the batch into **`users_raw`**, one row per Kafka event with the full payload as JSON (bronze layer).
   2. Applies the changes to **`users_silver`** (silver layer), which mirrors the transactional `users` postgers table:
      - CDC operation `r` (snapshot read) / `c` (create): appends new rows.
      - CDC operation `d` (delete): loads deleted IDs into `users_staging_del`, then a `MERGE` sets `deleted_at` (soft delete).
      - CDC operation `u` (update): loads the new values into `users_staging_upd`, then a `MERGE` updates the matching row.
   3. Commits the Kafka offsets manually. Offsets are committed only after BigQuery has the data, so delivery is at-least-once.
5. **Error handling.** A message that cannot be processed is sent to `pg.public.users_dlq`, with its original topic, partition, offset, timestamp, key and operation in the message headers.
6. **Graceful shutdown.** On `SIGINT` / `SIGTERM` the consumer stops polling, flushes what is left in the batch, commits and closes.


### Debezium CDC operation types

| op | Operation | Meaning |
|----|-----------|---------|
| `c` | Create | A new row was inserted (INSERT) |
| `u` | Update | An existing row was updated (UPDATE) |
| `d` | Delete | An existing row was deleted (DELETE) |
| `r` | Read | An existing row was read during the initial snapshot |

### BigQuery tables

All tables are in the `faker-ecom-project.kafka_users` dataset. 

The consumer adds the value of the `BQ_TABLE_SUFFIX` environment variable to the end of every table name, so production and test data go to different BigQuery tables:

| Environment | `BQ_TABLE_SUFFIX` | BigQuery tables the consumer writes to |
|---|---|---|
| Production | not set (default `""`) | `users_raw`, `users_silver`, `users_staging_del`, `users_staging_upd` |
| Tests (CI) | `_it` | `users_raw_it`, `users_silver_it`, `users_staging_del_it`, `users_staging_upd_it` |

The schemas below use the production table names.

#### `users_raw` (bronze)

One row per Kafka message.

| Field | Type | Mode | Description |
|---|---|---|---|
| `msg_topic` | STRING | REQUIRED | Kafka topic |
| `msg_partition` | INT64 | REQUIRED | Kafka partition |
| `msg_offset` | INT64 | REQUIRED | Kafka offset |
| `created_at` | STRING | REQUIRED | Event time (`ts_ms`, Taipei time) |
| `operation` | STRING | REQUIRED | Debezium `op`: `c`, `u`, `d` or `r` |
| `user_id` | STRING | REQUIRED | ID of the changed user |
| `payload` | STRING | REQUIRED | Full Debezium payload as JSON |

#### `users_silver` (silver)

One row per user, mirroring the Postgres `users` table.

| Field | Type | Mode | Description |
|---|---|---|---|
| `user_id` | STRING | REQUIRED | User ID |
| `name` | STRING | REQUIRED | |
| `email` | STRING | REQUIRED | |
| `gender` | STRING | REQUIRED | |
| `birth_date` | DATE | REQUIRED | |
| `joined_at` | DATETIME | REQUIRED | `created_at` of the row in Postgres |
| `membership` | STRING | REQUIRED | |
| `created_at` | DATETIME | REQUIRED | Event time of the `c` (insert) or `r` (snapshot) event |
| `deleted_at` | DATETIME | NULLABLE | Event time of the delete; `NULL` if the user still exists |

#### `users_staging_del` (staging)

Holds the deleted users of one flush for the delete operation. Replaced on every flush.

| Field | Type | Mode | Description |
|---|---|---|---|
| `user_id` | STRING | NULLABLE | ID of the deleted user |
| `deleted_at` | DATETIME | NULLABLE | Event time of the delete |

#### `users_staging_upd` (staging)

Holds the updated users of one flush for the update operation. Replaced on every flush.

| Field | Type | Mode | Description |
|---|---|---|---|
| `user_id` | STRING | NULLABLE | ID of the updated user |
| `name` | STRING | NULLABLE | |
| `email` | STRING | NULLABLE | |
| `gender` | STRING | NULLABLE | |
| `birth_date` | DATE | NULLABLE | |
| `joined_at` | DATETIME | NULLABLE | `created_at` of the row in Postgres |
| `membership` | STRING | NULLABLE | |

<br>

## 3. Tests

Tests use `pytest`.

| Suite | Type | Needs | What it checks |
|---|---|---|---|
| [tests/pgdb/test_crud.py](tests/pgdb/test_crud.py) | Integration | Postgres | The CRUD helpers in [src/pgdb/crud/](src/pgdb/crud/):<br>• **Insert** adds one row or several rows<br>• **Update** changes only the matching row and only the given columns<br>• **Delete** removes only the matching row, and removes nothing when no row matches<br>• **Select all** returns every row as a dict, or `[]` for an empty table<br>• **Select with filter** returns only the matching rows, or `[]` when none match<br>• **Select random** returns one existing row, or `[]` for an empty table<br><br>Runs against a temporary `test_user_crud` table that is created and dropped for each test ([conftest.py](tests/pgdb/conftest.py)), so the real `users` table is never touched. |
| [tests/kfk/helper_fn/test_msg_de_serialize.py](tests/kfk/helper_fn/test_msg_de_serialize.py) | Unit | Nothing | Converting Kafka messages between dict and bytes:<br>• **Encode** returns valid JSON bytes, escapes non-ASCII text, and raises `TypeError` for values that are not JSON-serializable<br>• **Decode** reads simple and nested Debezium-style payloads and UTF-8 text<br>• **Decode** raises an error for invalid JSON, invalid UTF-8 and `None` (a Kafka tombstone message)<br>• **Round trip:** decoding an encoded dict gives back the same dict |
| [tests/kfk/helper_fn/test_msg_ts_convert.py](tests/kfk/helper_fn/test_msg_ts_convert.py) | Unit | Nothing | Converting Debezium dates and timestamps back to strings:<br>• `days_to_date`: days since epoch → `YYYY-MM-DD`, including negative days and a leap day; raises `OverflowError` when out of range<br>• `micros_to_datetime`: microseconds since epoch → UTC datetime with exactly 6 fraction digits and no time zone suffix<br>• `epoch_ms_to_taipei_datetime`: milliseconds since epoch → Taipei time (UTC+8) with no time zone suffix, including a value that crosses midnight |
| [tests/kfk/integration/test_kafka_to_bq.py](tests/kfk/integration/test_kafka_to_bq.py) | End-to-end | Full stack, running docker, debezium, Kafka consumer, BigQuery | Makes a change in Postgres `users`, then queries `users_silver_it` every 5 s (up to 120 s) until the change appears:<br>• **Insert:** exactly one row appears, `birth_date` is a DATE, `joined_at` and `created_at` are DATETIMEs, and `deleted_at` is `NULL`<br>• **Delete:** the row is kept, and `deleted_at` is set to a DATETIME (soft delete)<br>• **Update:** `name`, `email` and `membership` have the new values, and `deleted_at` is still `NULL` |

Running the tests:

```bash
# Postgres CRUD tests (Postgres container must be running)
uv run pytest tests/pgdb -v

# Unit tests only (no services needed)
uv run pytest tests/kfk/helper_fn -v

# End-to-end tests: start the consumer against the *_it tables first
BQ_TABLE_SUFFIX="_it" uv run python -m src.kfk.consumer             # terminal 1
BQ_TABLE_SUFFIX="_it" uv run pytest tests/kfk/integration -v -s     # terminal 2
```

`-v` shows each test name. `-s` shows `print` output.

<br>

## 4. CI flow

The workflow is defined in [.github/workflows/ci.yml](.github/workflows/ci.yml). 

It runs on every push to `main`, and it can also be started by hand (`workflow_dispatch`).

```mermaid
flowchart TD
    direction TD
    A[Checkout + set up uv] --> C[Write environment variables from secret]
    C --> D[docker compose up -d]
    D --> G[Run initialize.py<br/>Debezium connector: RUNNING]
    G --> H[Create topic pg.public.users] --> I[Start Kafka consumer in background]
    I --> J[pytest tests/pgdb]
    J --> K[pytest tests/kfk]
    K --> L[Print consumer logs<br/>docker logs on failure]
```

<br>

## 5. Setup

### Prerequisites

- Docker and Docker Compose
- Python 3.12 and `uv`
- A GCP project with BigQuery and a `kafka_users` dataset, plus a **service account JSON key** that can create tables, load data and run queries in it.
    - The project ID `faker-ecom-project` is hard-coded in [consumer.py](src/kfk/consumer.py) and [test_kafka_to_bq.py](tests/kfk/integration/test_kafka_to_bq.py). Change it there to use your own project.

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
| Debezium Connect REST API | `localhost:8083` |
| Kafka UI | http://localhost:8080 |
| pgAdmin | http://localhost:5050 |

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

Insert, update or delete rows in `users` postgres table or with [helper_cdc.py](src/kfk/helper_cdc.py)). Then check:

- Kafka UI: new messages on the `pg.public.users` topic.
- BigQuery: new rows in `users_raw` and the updated state in `users_silver`.

### Tear down

```bash
docker compose down        # stop containers, keep data
# or
docker compose down -v     # stop containers and delete all volumes
```
