# ETL Kafka → Postgres (learning project)

## Stack
- Go
- Kafka (KRaft, single broker) via `apache/kafka:3.8.0`
- Postgres 16

## Run


## Pipeline
1. `producer` → Kafka topic `events.raw`
2. `extractor` → consume
3. `transformer` → validate + normalize
4. `loader` → Postgres `events` table
5. `pipeline` → wires 2–4 with at-least-once semantics

## Semantics
- **At-least-once:** Kafka offsets are committed only after the loader
  returns. If the process dies mid-batch, the batch is re-read on restart.
- **Idempotent sink:** `loader` uses `INSERT ... ON CONFLICT (id) DO NOTHING`,
  so re-processing is safe.
- **Poison messages:** transformer rejections are logged and skipped;
  offsets still advance so the consumer does not loop forever.

## Ports
- Kafka: `localhost:9092`
- Postgres: `localhost:5433`