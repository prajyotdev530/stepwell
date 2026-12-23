LINT = GOTOOLCHAIN=$(shell go env GOVERSION) go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0
SQLC = go run github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1
BUF  = go run github.com/bufbuild/buf/cmd/buf@v1.76.0

.PHONY: check lint test generate db build web demo crashtest bench

check: lint test

lint:
	$(LINT) run ./...

test:
	go test -race ./...

build:
	go build -o bin/ ./cmd/stepwell ./crashtest

web:
	cd web && npm ci && npm run build

demo:
	./examples/loan/demo.sh

crashtest: build
	./bin/crashtest $(or $(ARGS),-report crashtest/report.md)

bench: build
	go run ./bench

generate:
	$(SQLC) generate
	$(BUF) generate

db: ## PostgreSQL alone, for development
	docker run --rm -d --name stepwell-dev-db -e POSTGRES_PASSWORD=stepwell -p 127.0.0.1:5433:5432 postgres:17-alpine
