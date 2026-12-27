.PHONY: up down run test test-integration demo loadtest

DB_TEST_DSN ?= postgres://payment_user:payment_password@localhost:5433/payments?sslmode=disable
REDIS_TEST_ADDR ?= localhost:6379

up: ## Start PostgreSQL, PgBouncer and Redis
	docker compose up -d --wait

down:
	docker compose down

run:
	go run ./cmd/api

test: ## Unit tests only
	go test -race ./...

test-integration: ## All tests; needs `make up`
	DB_TEST_DSN="$(DB_TEST_DSN)" REDIS_TEST_ADDR="$(REDIS_TEST_ADDR)" go test -race -count=1 ./...

demo: ## Lost-response recovery walkthrough; needs `make up`
	./scripts/demo.sh

loadtest: ## Needs a running API
	go run ./cmd/loadtest
