export GOBIN := $(CURDIR)/bin

.PHONY: up down reset tools generate lint test

up:
	docker compose up --build --detach --wait --wait-timeout 120 api worker pspsim prometheus grafana jaeger

down:
	docker compose down

reset:
	docker compose down --volumes

tools:
	go install github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1
	go install github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@v2.9.0
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0

generate:
	bin/sqlc generate
	bin/oapi-codegen -config api/codegen.yaml api/openapi.yaml

lint:
	bin/golangci-lint run ./...

test:
	go test -race ./...
