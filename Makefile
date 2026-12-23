POSTGRES_DSN ?= postgres://etl:etl@localhost:5433/etl?sslmode=disable
GOOSE_VERSION ?= v3.30.2

.PHONY: up up-full down down-full logs psql create-topics \
        fmt fmt-check vet check test test-integration \
        run-producer consume-producer consume-dlq run-consumer run-replay poison \
        healthz readyz metrics \
        db-migrate db-migrate-down db-status db-reset refresh-mv \
        docker-build docker-run-consumer

up:
	docker compose up -d

up-full: bin/consumer
	docker compose --profile full up -d --build
	@for i in $$(seq 1 60); do \
		if docker compose exec -T postgres psql -U etl -d etl -c 'SELECT 1' >/dev/null 2>&1; then \
			break; \
		fi; \
		echo "waiting for postgres..."; sleep 2; \
	done
	$(MAKE) db-migrate

down:
	docker compose down

down-full:
	docker compose --profile full down

logs:
	docker compose logs -f

psql:
	@for i in $$(seq 1 60); do \
		if docker compose exec -T postgres psql -U etl -d etl -c 'SELECT 1' >/dev/null 2>&1; then \
			break; \
		fi; \
		echo "waiting for postgres (attempt $$i/60)..."; sleep 2; \
	done
	docker compose exec postgres psql -U etl -d etl

create-topics:
	bash scripts/create-topics.sh

# --- hygiene / tests -------------------------------------------------------

fmt:
	gofmt -w .

fmt-check:
	@files=$$(gofmt -l .); \
	if [ -n "$$files" ]; then \
		echo "These files need gofmt:"; \
		echo "$$files"; \
		exit 1; \
	fi

vet:
	go vet ./...

check: fmt-check vet
	go build ./...
	go test -race -count=1 -timeout 5m ./...

test:
	go test -race -count=1 ./...

test-integration:
	@docker image inspect confluentinc/confluent-local:7.5.0 >/dev/null 2>&1 || \
		(echo "pulling confluentinc/confluent-local:7.5.0 (first run only, ~1GB)..."; \
		 docker pull confluentinc/confluent-local:7.5.0)
	@docker image inspect postgres:16-alpine >/dev/null 2>&1 || \
		docker pull postgres:16-alpine
	go test -race -count=1 -tags=integration -timeout 20m ./...

# --- running ---------------------------------------------------------------

run-producer:
	go run ./cmd/producer

consume-producer:
	docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server localhost:9092 --topic events.raw --from-beginning

consume-dlq:
	docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server localhost:9092 --topic events.dlq --from-beginning

run-consumer:
	go run ./cmd/consumer

run-replay:
	go run ./cmd/replay -limit 1

poison:
	@printf '%s\n' '{"id":"not-a-uuid","user_id":"user-x","event_type":"purchase","amount":1.0,"created_at":"2026-01-01T00:00:00Z"}' | \
	docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
		--bootstrap-server localhost:9092 --topic events.raw

healthz:
	curl -sS -w '\n%{http_code}\n' localhost:8080/healthz

readyz:
	curl -sS -w '\n%{http_code}\n' localhost:8080/readyz

metrics:
	curl -sS localhost:8080/metrics | grep '^etl_' || true

# --- migrations -------------------------------------------------------------

db-migrate:
	go run github.com/pressly/goose/v3/cmd/goose@$(GOOSE_VERSION) -dir migrations postgres "$(POSTGRES_DSN)" up

db-migrate-down:
	go run github.com/pressly/goose/v3/cmd/goose@$(GOOSE_VERSION) -dir migrations postgres "$(POSTGRES_DSN)" down

db-status:
	go run github.com/pressly/goose/v3/cmd/goose@$(GOOSE_VERSION) -dir migrations postgres "$(POSTGRES_DSN)" status

db-reset:
	docker compose exec postgres psql -U etl -d etl -c 'DROP SCHEMA public CASCADE; CREATE SCHEMA public; GRANT ALL ON SCHEMA public TO etl;'
	$(MAKE) db-migrate

refresh-mv:
	docker compose exec postgres psql -U etl -d etl -c 'REFRESH MATERIALIZED VIEW CONCURRENTLY daily_purchases;'

# --- docker packaging -------------------------------------------------------

bin/consumer:
	@mkdir -p bin
	CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o bin/consumer ./cmd/consumer

docker-build: bin/consumer
	docker compose --profile full build

docker-run-consumer: docker-build
	docker compose --profile full up -d consumer