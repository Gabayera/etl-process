# Target Architecture

This document describes the architecture this project is growing into. It is the
reference for every phase of the roadmap: when a design question comes up, the
answer should either be here or be recorded as a decision in `docs/adr/`.

The current system (a Kafka → Postgres event pipeline) is not thrown away. It
becomes the **ingestion layer** of a larger platform whose end goal is a
**Kimball-style dimensional data warehouse**.

---

## 1. Goals and principles

| Principle | What it means in practice |
|---|---|
| **Learn by building** | Core mechanics (SCD2, surrogate-key lookup, exactly-once loading) are hand-written in Go first, then re-implemented with industry tools (dbt, Dagster) for comparison. |
| **Layered data** | Data moves through clearly separated layers: `raw` → `staging` → `dw` → `mart`. Each layer has one job and a written contract (section 5). |
| **Raw is immutable** | Nothing in `raw` is updated or deleted. Every downstream layer can be dropped and rebuilt from `raw`. |
| **Idempotent everything** | Every load can be re-run safely. Re-processing the same input produces the same output and no duplicates. |
| **Source ≠ warehouse** | The operational database (`shop`) and the analytical database (`etl`) are separate systems, exactly as in a real company. The warehouse never queries the source directly; it only receives changes through Kafka. |
| **Observable** | Every component exposes metrics; data quality and freshness are measured, not assumed. |

---

## 2. System overview

```mermaid
flowchart LR
    subgraph SRC["Sources"]
        SIM["simulator<br/>(cmd/simulator)"]
        SHOP[("shop-db<br/>Postgres OLTP, 3NF<br/>wal_level=logical")]
        CLICK["clickstream producer<br/>(cmd/producer)"]
        SIM -->|"INSERT / UPDATE"| SHOP
    end

    subgraph ING["Ingestion"]
        DBZ["Kafka Connect<br/>+ Debezium"]
        SR["Schema Registry"]
        K[("Kafka<br/>cdc.shop.* / events.raw / *.dlq")]
        CONS["consumer<br/>(cmd/consumer)"]
        REPLAY["replay<br/>(cmd/replay)"]
        SHOP -->|"WAL / logical replication"| DBZ
        DBZ --> K
        CLICK --> K
        DBZ -.->|"register schemas"| SR
        CONS -.->|"fetch schemas"| SR
        K --> CONS
        K -.->|"DLQ"| REPLAY
        REPLAY -.-> K
    end

    subgraph WH["etl-db (Postgres warehouse)"]
        RAW[("raw.*<br/>append-only")]
        STG[("staging.*<br/>typed, deduplicated")]
        DW[("dw.*<br/>Kimball star schemas")]
        MART[("mart.*<br/>aggregates")]
        CONS -->|"COPY + offsets in same tx"| RAW
        RAW --> STG --> DW --> MART
    end

    subgraph XF["Transformation & orchestration"]
        DWL["dwload (Go)<br/>→ later dbt"]
        ORCH["Dagster<br/>(Phase 6)"]
        ORCH -.-> DWL
    end
    DWL -.->|"builds"| STG
    DWL -.->|"builds"| DW

    subgraph SRV["Serving"]
        BI["Metabase / Superset"]
    end
    DW --> BI
    MART --> BI

    subgraph OBS["Observability"]
        PROM["Prometheus"] --> GRAF["Grafana"]
        OTEL["OpenTelemetry"]
    end
```

Plain-text version:

```
SOURCES                    INGESTION                               WAREHOUSE (etl-db)                    SERVING
simulator ─▶ shop-db ─WAL─▶ Debezium ─┐
                                      ├─▶ Kafka ─▶ consumer ─▶ raw.* ─▶ staging.* ─▶ dw.* ─▶ mart.* ─▶ BI
clickstream producer ─────────────────┘   │  ▲        (Go)              └──── dwload (Go → dbt) ────┘
                                          ▼  │                                orchestrated by Dagster
                          Schema Registry   DLQ ⇄ replay
```

---

## 3. Components

### 3.1 Sources

| Component | Role | Notes |
|---|---|---|
| **shop-db** | Operational (OLTP) database of a fictional online shop. Normalized (3NF). | Separate Postgres container. `wal_level=logical` so Debezium can read changes. Has its own migrations in `migrations/oltp/`. |
| **simulator** (`cmd/simulator`) | Generates realistic business activity against `shop-db`. | Creates customers, places orders, changes addresses and loyalty tiers, changes prices, ships orders days later. Must produce **attribute history** (the raw material for SCD2) and realistic distributions (skew, seasonality). |
| **clickstream producer** (`cmd/producer`) | Publishes behavioral events (page views, logins, add-to-cart) directly to Kafka. | Evolution of today's producer. Events reference real `customer_id`s and `product_id`s from `shop-db` so they can join with conformed dimensions. |

#### shop-db entities (Phase 1)

```
customers ──< addresses
customers ──< orders ──< order_items >── products >── categories
                │
                └──< shipments
products ──< product_prices   (price history, optional: or rely on CDC history)
```

Key point: in the OLTP database, an address change is an `UPDATE` that **overwrites**
the old value. The history only survives because CDC captures every change into
`raw`. That is the main reason this architecture has a CDC-fed raw layer.

### 3.2 Ingestion

| Component | Role |
|---|---|
| **Kafka** | Durable log between sources and warehouse. Single broker (KRaft) at first; multi-broker in elective Phase 11. |
| **Kafka Connect + Debezium** | Reads the `shop-db` WAL and publishes one topic per table with the CDC envelope (`before`, `after`, `op`, `ts_ms`, `source.lsn`). |
| **Schema Registry** | Stores Avro/Protobuf schemas for every topic and enforces compatibility (backward by default). |
| **consumer** (`cmd/consumer`) | The existing Go pipeline, generalized: fetch → decode (schema-aware) → validate → load into `raw`. Keeps DLQ, retry, circuit breaker, metrics and health endpoints. |
| **replay** (`cmd/replay`) | Moves messages from a DLQ topic back to its source topic after a fix. |

#### Kafka topics

| Topic | Producer | Key | Value | Notes |
|---|---|---|---|---|
| `cdc.shop.public.customers` | Debezium | `customer_id` | CDC envelope | One topic per source table, same pattern for `addresses`, `products`, `categories`, `orders`, `order_items`, `shipments`. |
| `events.raw` | clickstream producer | `customer_id` | clickstream event | Existing topic. Keyed by customer so one customer's events stay ordered. |
| `events.dlq`, `cdc.dlq` | consumer | original key | original payload + reason headers | Poison messages. |

Naming rule: `<kind>.<system>.<schema>.<table>` for CDC, `<domain>.<stage>` for events.

#### Delivery semantics

- **Today:** at-least-once. Offsets are committed to Kafka after the load, and an
  idempotent `ON CONFLICT DO NOTHING` sink absorbs duplicates.
- **Target (Phase 3):** effectively exactly-once. The consumer stores its offsets
  in Postgres, **in the same transaction** as the rows it loads:

  ```
  BEGIN
    COPY batch → temp staging table
    INSERT INTO raw.<table> SELECT ... ON CONFLICT DO NOTHING
    INSERT INTO raw.ingest_offsets (consumer_group, topic, partition, next_offset)
      ON CONFLICT (...) DO UPDATE SET next_offset = EXCLUDED.next_offset
  COMMIT
  ```

  On startup (and on every partition assignment) the consumer reads
  `raw.ingest_offsets` and seeks to those positions, so Kafka's committed offsets
  are no longer the source of truth.

### 3.3 Warehouse database (`etl-db`)

One Postgres database, four schemas:

| Schema | Built by | Purpose |
|---|---|---|
| `raw` | consumer | Exact copy of what arrived, plus ingestion metadata. Append-only. |
| `staging` | dwload / dbt | Typed, cleaned, deduplicated, source-shaped data. "Current state" and "change history" views of each source table. |
| `dw` | dwload / dbt | Kimball dimensional model: conformed dimensions and fact tables. |
| `mart` | dwload / dbt | Aggregate fact tables and materialized views for dashboards. |

The existing `public.events` table and `daily_purchases` materialized view are
migrated into `raw` and `mart` respectively during Phase 3.

### 3.4 Transformation and orchestration

| Stage | Phase | Implementation |
|---|---|---|
| Hand-written | 4–5 | `cmd/dwload` + `internal/warehouse/...`: Go jobs that run SQL in transactions to build `staging` and `dw` incrementally. Each job records a high-water mark (`dw.load_watermarks`) so it only processes new `raw` rows. |
| Tooling | 6 | The same logic re-implemented in `dbt/` (models, snapshots, incremental models, tests), orchestrated by Dagster (schedules, sensors, partitioned backfills). The Go version is kept for comparison. |

### 3.5 Serving

Metabase or Superset connects read-only to `dw` and `mart`. Dashboards are built
only on the dimensional model, never on `raw` or `staging`.

### 3.6 Observability

| Signal | Tool | Examples |
|---|---|---|
| Metrics | Prometheus + Grafana | Existing `etl_*` metrics, consumer lag, rows per layer, dwload duration, rejected rows. |
| Traces | OpenTelemetry | Trace context propagated in Kafka headers: producer → consumer → raw load. |
| Data quality | dbt tests / Soda (Phase 7) | Uniqueness of natural key + `is_current`, referential integrity of facts → dimensions, row-count reconciliation `shop-db` ↔ `dw`, freshness SLAs. |

---

## 4. End-to-end example: one order

1. The **simulator** inserts an `orders` row and three `order_items` rows in `shop-db`, then commits.
2. **Debezium** reads the commit from the WAL and publishes four `op = c` messages to `cdc.shop.public.orders` and `cdc.shop.public.order_items`.
3. The **consumer** fetches the batch, decodes it with the registered schema, and in one transaction appends the rows to `raw.orders` and `raw.order_items` and advances `raw.ingest_offsets`.
4. Two days later the simulator updates the customer's address. Debezium emits an `op = u` message with `before` and `after`, and the consumer appends it to `raw.addresses`.
5. **dwload** runs:
   - `staging` picks up the new raw rows and deduplicates them by (natural key, source LSN).
   - `dim_customer` detects the changed hash diff. It expires the current row (`valid_to = change time`, `is_current = false`) and inserts a new version with a new surrogate key.
   - `fact_order_line` gets three rows. Each looks up `customer_key` **as of the order time**, so the order stays attached to the old address version.
6. **BI** can now show revenue by "region at time of order" (joins on `customer_key`) and by "current region" (joins through `customer_id` to the `is_current` row), and the two give different, correct answers.

---

## 5. Layer contracts

### 5.1 `raw`

- One table per source table / event stream: `raw.customers`, `raw.orders`, `raw.clickstream_events`, ...
- Columns: the source payload (CDC `before` / `after` as `JSONB` or typed columns), plus:

  | Column | Type | Meaning |
  |---|---|---|
  | `kafka_topic` | `TEXT` | Origin topic |
  | `kafka_partition` | `INT` | Origin partition |
  | `kafka_offset` | `BIGINT` | Origin offset |
  | `op` | `CHAR(1)` | CDC operation `c` / `u` / `d` / `r` (snapshot); `c` for events |
  | `source_ts` | `TIMESTAMPTZ` | When the change happened in the source |
  | `ingested_at` | `TIMESTAMPTZ` | When the consumer loaded it |

- Unique key `(kafka_topic, kafka_partition, kafka_offset)` makes re-delivery harmless.
- Partitioned by `ingested_at` (monthly). Partitions are created by a maintenance job, not hardcoded.
- **Never updated, never deleted.**

### 5.2 `staging`

- Source-shaped (same entities as `shop-db`), but typed and cleaned.
- Two forms per entity:
  - `staging.<entity>_history`: every version, with `valid_from` / `valid_to` derived from `source_ts`.
  - `staging.<entity>_current`: the latest version per natural key, with deletes applied.
- Deduplication rule: one row per (natural key, source position). Later source position wins.
- Fully rebuildable from `raw`.

### 5.3 `dw`

- Kimball dimensional model (section 6). Only surrogate keys are used for joins between facts and dimensions.
- Fully rebuildable from `staging`.

### 5.4 `mart`

- Aggregate fact tables and materialized views derived only from `dw`.

---

## 6. Dimensional model (`dw`)

The detailed bus matrix lives in `docs/bus-matrix.md` (written at the start of Phase 4).
This section fixes the conventions and the planned tables.

### 6.1 Conventions

| Topic | Rule |
|---|---|
| Naming | `dim_<name>`, `fact_<process>`, columns `snake_case`. Surrogate keys `<dim>_key`, natural keys keep the source name (`customer_id`). |
| Surrogate keys | `BIGINT GENERATED ALWAYS AS IDENTITY`, except `date_key` (`INT`, `YYYYMMDD`) and `time_key` (`INT`, `HHMM`). |
| Unknown member | Every dimension has a row with key `-1` ("Unknown") and, where useful, `-2` ("Not applicable"). Fact foreign keys are never `NULL`. |
| SCD2 columns | `valid_from TIMESTAMPTZ`, `valid_to TIMESTAMPTZ` (open rows use `'9999-12-31'`), `is_current BOOLEAN`, `row_hash TEXT` (hash of the Type 2 attributes, used for change detection). |
| Time semantics | Validity is based on **source time** (`source_ts`), not load time, so late loads still produce correct history. |
| Audit columns | `dw_inserted_at`, `dw_updated_at`, `dw_batch_id` on every table. |
| Money | `NUMERIC(12,2)`. Never floating point. |
| Integrity | Unique index on `(natural key) WHERE is_current` for every SCD2 dimension. Foreign keys from facts to dimensions. |

### 6.2 Planned dimensions

| Dimension | Phase | SCD policy | Notes |
|---|---|---|---|
| `dim_date` | 4 | static | Generated, not sourced. Calendar and fiscal attributes, holidays. Role-played as order date, ship date, delivery date. |
| `dim_time` | 5 | static | Minute grain, for clickstream. |
| `dim_customer` | 4 | Type 2: address region / city, segment. Type 1: name / email corrections | Conformed across orders and clickstream. |
| `dim_customer_tier` | 5 | mini-dimension | Rapidly changing attribute (loyalty tier) split out of `dim_customer`. |
| `dim_product` | 4 | Type 2: category, brand. Type 1: description fixes | List price stays in the fact (price at time of sale), not in the dimension. |
| `dim_category` + `bridge_product_category` | 5 | Type 1 | Bridge table for products in several categories. |
| `dim_order_profile` | 5 | junk | Payment method × gift flag × coupon used. |
| `dim_channel` | 5 | Type 1 | web / mobile / marketplace. |

### 6.3 Planned facts

| Fact table | Phase | Type | Grain | Main measures |
|---|---|---|---|---|
| `fact_order_line` | 4 | transaction | one row per order line | quantity, unit price, discount, net amount. `order_id` as a degenerate dimension. |
| `fact_order_fulfillment` | 5 | accumulating snapshot | one row per order, updated as milestones occur | ordered / paid / shipped / delivered date keys, lag days between milestones |
| `fact_inventory_daily` | 5 | periodic snapshot | one row per product per day | quantity on hand (semi-additive) |
| `fact_page_view` | 5 | factless / event | one row per page view | count only; enables conversion analysis |
| `mart.agg_sales_daily_category` | 5 | aggregate | day × category | summed measures |

### 6.4 Planned bus matrix (initial draft)

|                          | date | customer | product | channel | order profile |
|--------------------------|:----:|:--------:|:-------:|:-------:|:-------------:|
| Order lines              |  ✔   |    ✔     |    ✔    |    ✔    |       ✔       |
| Order fulfillment        |  ✔ (role-played) | ✔ |    |    ✔    |               |
| Inventory (daily)        |  ✔   |          |    ✔    |         |               |
| Page views (clickstream) |  ✔   |    ✔     |    ✔    |    ✔    |               |

Shared columns are conformed dimensions, which make drill-across queries possible (for example, page views → orders conversion by product and channel).

### 6.5 Load order and late data

```
dim_date (once)
  → dimensions (Type 1 updates, then Type 2 expire + insert)
    → facts (surrogate-key lookup as of event time)
      → aggregates / marts
```

- **Late-arriving dimension** (a fact references a customer that isn't in `dim_customer` yet): insert an *inferred member* row (natural key only, attributes "Unknown", flagged `is_inferred = true`) and use its key. When the real data arrives, update the inferred row in place (Type 1) instead of creating a new version.
- **Late-arriving fact** (an old order arrives after dimension changes): the lookup uses `valid_from <= event_time < valid_to`, so it still finds the version that was valid at the time.

---

## 7. Code layout (target)

```
cmd/
  simulator/          # Phase 1: business activity generator for shop-db
  producer/           # clickstream producer (existing, extended)
  consumer/           # ingestion pipeline (existing, generalized)
  replay/             # DLQ replay (existing)
  dwload/             # Phase 4: builds staging, dw and mart
internal/
  ingest/             # existing extractor, transformer, loader, pipeline, dlq (moved here)
  cdc/                # Phase 2: CDC envelope decoding, schema registry client
  offsets/            # Phase 3: Postgres-backed offset store
  warehouse/
    dim/              # dimension loaders (Type 1, Type 2, inferred members)
    fact/             # fact loaders and surrogate-key lookup
    scd/              # shared SCD2 logic (hash diff, expire / insert)
  simulator/          # Phase 1: domain model and generators
  retry/ circuit/ metrics/ health/ config/ testhelper/   # existing, shared
migrations/
  oltp/               # shop-db schema
  raw/                # raw schema + ingest_offsets
  dw/                 # staging, dw and mart schemas
connect/              # Phase 2: Debezium connector configs (JSON)
schemas/              # Phase 2: Avro / Protobuf schemas
dbt/                  # Phase 6
orchestration/        # Phase 6: Dagster project
docs/
  architecture.md     # this file
  bus-matrix.md       # Phase 4
  adr/                # architecture decision records (NNNN-title.md)
```

---

## 8. Runtime topology (docker compose)

| Service | Image | Host port | Phase |
|---|---|---|---|
| `kafka` | `apache/kafka:3.8.0` | 9092 | existing |
| `etl-db` (today `postgres`) | `postgres:16-alpine` | 5433 | existing |
| `shop-db` | `postgres:16-alpine` with `wal_level=logical` | 5434 | 1 |
| `connect` | Debezium Connect | 8083 | 2 |
| `schema-registry` | Confluent / Apicurio | 8081 | 2 |
| `consumer` | built from `Dockerfile` | 8080 | existing |
| `prometheus`, `grafana` | official images | 9090, 3000 | 7 |
| `metabase` | official image | 3001 | 4–5 |
| `dagster` | official images | 3002 | 6 |

Use compose profiles to start only what a phase needs (`core`, `cdc`, `observability`, `bi`).

---

## 9. Testing strategy

| Level | What | How |
|---|---|---|
| Unit | Transformers, CDC decoding, hash diff, SCD decision logic | Plain `go test`, table-driven, fuzz tests for decoders. |
| Integration | Consumer → raw (including offset / transaction behavior), dwload SCD2 and fact loads | `-tags=integration` with testcontainers (Kafka, Postgres). |
| Data tests | Uniqueness, referential integrity, SCD2 invariants (no overlapping validity ranges, exactly one current row per natural key) | SQL assertions in Go integration tests; later dbt tests. |
| End to end | simulator → shop-db → Debezium → Kafka → raw → dw | Compose stack in CI (nightly), reconciliation queries comparing source and warehouse counts. |

---

## 10. Phase mapping

| Phase | Builds |
|---|---|
| 0 | Housekeeping, CI |
| 1 | `shop-db`, `migrations/oltp`, `cmd/simulator` |
| 2 | Debezium, Schema Registry, `internal/cdc`, consumer reads CDC topics |
| 3 | `raw` schema, `internal/offsets`, exactly-once loading, partition maintenance |
| 4 | `staging`, `dim_date`, `dim_customer`, `dim_product`, `fact_order_line`, `cmd/dwload`, `docs/bus-matrix.md`, BI tool |
| 5 | Snapshot and factless facts, junk / mini / role-playing dimensions, bridge, aggregates, drill-across |
| 6 | `dbt/`, `orchestration/` |
| 7–11 | Electives: data quality and observability, OLAP engine, stream processing, lakehouse, platform and scale |

---

## 11. Open decisions

Record each of these as an ADR in `docs/adr/` when it is decided.

| # | Question | Default proposal |
|---|---|---|
| 1 | Avro or Protobuf for CDC and event payloads? | Avro (Debezium's best-supported path), Protobuf for clickstream if you want to compare. |
| 2 | Confluent Schema Registry or Apicurio? | Confluent (most documentation). |
| 3 | `raw` payload as `JSONB` or typed columns? | `JSONB` for `before` / `after` plus a few extracted typed columns. Keeps raw schema-agnostic. |
| 4 | Money representation in Go | Integer cents (`int64`) in Go, `NUMERIC(12,2)` in SQL. |
| 5 | Orchestrator | Dagster (asset-based model maps well to warehouse tables). |
| 6 | BI tool | Metabase (lighter than Superset). |
