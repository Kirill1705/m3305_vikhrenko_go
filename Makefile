SHELL := /bin/sh
GO ?= go
GOLANGCI_LINT ?= golangci-lint
PROTOC ?= protoc
PROTO_INCLUDE ?= /usr/include

DOCKER ?= docker
DOCKER_IMAGE ?= trip-service:lab5
DOCKER_CONTAINER ?= tripgo-lab5
DOCKER_STOP_TIMEOUT ?= 30
DOCKER_BUILD_NETWORK ?= host
DOCKER_ENV := HTTP_ADDR LOG_LEVEL SHUTDOWN_TIMEOUT HTTP_READ_TIMEOUT HTTP_READ_HEADER_TIMEOUT \
	HTTP_WRITE_TIMEOUT HTTP_IDLE_TIMEOUT HTTP_MAX_BODY_BYTES DATABASE_URL DATABASE_MAX_CONNS \
	DATABASE_MIN_CONNS DATABASE_MAX_CONN_LIFETIME DATABASE_CONNECT_TIMEOUT DATABASE_QUERY_TIMEOUT IDEMPOTENCY_TTL \
	OTEL_SERVICE_NAME OTEL_EXPORTER_OTLP_ENDPOINT OTEL_EXPORTER_OTLP_PROTOCOL OTEL_RESOURCE_ATTRIBUTES OTEL_TRACES_SAMPLER OTEL_METRIC_EXPORT_INTERVAL
DOCKER_ENV += POSITION_CHECK_INTERVAL POSITION_STALE_AFTER POSITION_SCAN_BATCH_SIZE POSITION_WORKERS POSITION_QUEUE_SIZE PUSH_REQUEST_TIMEOUT
DOCKER_ENV += GRPC_ADDR PUSH_GRPC_ADDR BROKER_BROKERS TRIP_EVENTS_TOPIC TRIP_COMMANDS_TOPIC TRIP_COMMANDS_DLQ_TOPIC CONSUMER_GROUP BROKER_TIMEOUT
DOCKER_ENV += PUSH_RETRY_MAX_ATTEMPTS PUSH_BACKOFF_INITIAL PUSH_BACKOFF_MAX PUSH_BACKOFF_MULTIPLIER PUSH_BACKOFF_JITTER +	PUSH_ATTEMPT_TIMEOUT PUSH_RATE_LIMIT_RPS PUSH_RATE_LIMIT_BURST PUSH_BREAKER_FAILURES PUSH_BREAKER_OPEN_FOR +	PUSH_BREAKER_PROBE_SUCCESSES BROKER_ATTEMPT_TIMEOUT OUTBOX_POLL_INTERVAL OUTBOX_BATCH_SIZE
PUSH_PROTO := push/v1/push.proto
PUSH_GO_MAP := M$(PUSH_PROTO)=github.com/Kirill1705/m3305_vikhrenko_go/internal/generated/push/v1

ifneq ($(wildcard .env.example),)
include .env.example
endif
ifneq ($(wildcard .env),)
include .env
endif
export

.PHONY: generate generate-proto migrate migrate-down migrate-status run build test docker-build docker-run test-integration lint fmt

generate: generate-proto
	$(GO) tool oapi-codegen --config api/oapi-codegen.yaml contracts/openapi/trip-service.openapi.yaml
	$(GO) generate ./internal/...

generate-proto:
	mkdir -p bin internal/generated
	$(GO) build -o bin/ google.golang.org/protobuf/cmd/protoc-gen-go google.golang.org/grpc/cmd/protoc-gen-go-grpc
	PATH="$(CURDIR)/bin:$$PATH" $(PROTOC) -I contracts/proto -I "$(PROTO_INCLUDE)" \
		--go_out=internal/generated --go_opt=paths=source_relative --go_opt=$(PUSH_GO_MAP) \
		--go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative --go-grpc_opt=$(PUSH_GO_MAP) \
		trip/v1/trip_service.proto $(PUSH_PROTO)

migrate:
	@GOOSE_DRIVER=postgres GOOSE_DBSTRING="$$DATABASE_URL" $(GO) tool goose -dir migrations up

migrate-down:
	@GOOSE_DRIVER=postgres GOOSE_DBSTRING="$$DATABASE_URL" $(GO) tool goose -dir migrations down

migrate-status:
	@GOOSE_DRIVER=postgres GOOSE_DBSTRING="$$DATABASE_URL" $(GO) tool goose -dir migrations status

build:
	$(GO) build -o bin/trip-service ./cmd/trip-service

run: build
	./bin/trip-service

test:
	mkdir -p bin
	$(GO) test -race -count=2 -coverprofile=coverage.out ./...
	awk 'NR == 1 || /\/internal\/(domain|usecase)\//' coverage.out > bin/domain-usecase.coverage
	$(GO) tool cover -func=bin/domain-usecase.coverage | tail -n 1

docker-build:
	$(DOCKER) build --network "$(DOCKER_BUILD_NETWORK)" -t "$(DOCKER_IMAGE)" .

docker-run: docker-build
	$(DOCKER) run --rm --name "$(DOCKER_CONTAINER)" --network host --stop-timeout "$(DOCKER_STOP_TIMEOUT)" $(foreach variable,$(DOCKER_ENV),--env $(variable)) "$(DOCKER_IMAGE)"

test-integration:
	$(GO) test -race -count=2 -tags integration ./internal/repository/...

lint:
	$(GOLANGCI_LINT) run

fmt:
	$(GOLANGCI_LINT) fmt
