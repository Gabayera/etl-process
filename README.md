# ETL Kafka → Postgres (learning project)

## Stack
- Go
- Kafka (KRaft, single broker) via `apache/kafka:3.8.0`
- Postgres 16

## Run

Prerequisites: Docker with Compose v2, Go matching the `go` directive in `go.mod`, GNU make.

### Quick start (whole stack)

```bash
cp .env.example .env
make up-full          # build consumer binary, docker compose --profile full up, wait for Postgres, run migrations