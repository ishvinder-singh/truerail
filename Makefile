export GOBIN := $(CURDIR)/bin

# A project of its own, so that the chaos run cannot touch the data of `make up`.
CHAOS := docker compose --project-name truerail-chaos --file compose.yaml --file deploy/chaos.yaml

.PHONY: up down reset tools generate lint alerts test cover vulnerabilities secrets postman e2e chaos load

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
	go install golang.org/x/vuln/cmd/govulncheck@v1.11.0

generate:
	bin/sqlc generate
	bin/oapi-codegen -config api/codegen.yaml api/openapi.yaml

lint:
	bin/golangci-lint run ./...

alerts:
	docker run --rm --volume $(CURDIR)/deploy/prometheus:/rules:ro --workdir /rules --entrypoint promtool \
		prom/prometheus:v3.17.0 test rules alerts_test.yml

test:
	go test -race ./...

cover:
	go test -coverpkg=./internal/... -coverprofile=coverage.out ./internal/... > /dev/null
	scripts/coverage.sh coverage.out

vulnerabilities:
	bin/govulncheck ./...

secrets:
	docker run --rm --volume $(CURDIR):/repo:ro ghcr.io/gitleaks/gitleaks:v8.30.1 git --redact --no-banner /repo

# Needs a stack started with `make up`.
postman:
	docker run --rm --network truerail_default --volume $(CURDIR)/postman:/etc/newman:ro postman/newman:6.1.3-alpine \
		run truerail.postman_collection.json --env-var base_url=http://api:8080 --env-var simulator_url=http://pspsim:9090

e2e:
	go test -count=1 -tags e2e -run TestJourney -v ./test/e2e

# Uses the same ports as `make up`, so run `make down` first.
chaos:
	$(CHAOS) up --build --detach --wait --wait-timeout 120 api worker pspsim
	go test -count=1 -tags e2e -run TestChaos -timeout 15m -v ./test/e2e; \
	status=$$?; $(CHAOS) logs api worker pspsim > chaos.log; $(CHAOS) down --volumes; exit $$status

# Needs a stack started with `make up`.
load:
	docker run --rm --network truerail_default --env BASE_URL=http://api:8080 --env RATE --env MERCHANTS \
		--volume $(CURDIR)/test/load:/scripts:ro grafana/k6:2.4.0 run --quiet /scripts/payments.js
