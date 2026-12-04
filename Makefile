.PHONY: test test-integration test-cover test-race lint docker-build compose-up compose-down \
	build cover tidy vuln sast fmt-check

test:
	go test ./...

# Tests de integración contra Mongo y RabbitMQ reales (docker compose up -d chat-mongo rabbitmq);
# sin ellos se saltan solos. internal/integration levanta sus propios contenedores con
# testcontainers (necesita Docker corriendo, no un broker ya levantado).
test-integration:
	go test -tags integration ./... -run Integration -count=1 -v

# Cobertura con reporte por función; el umbral del 70% (DoD) se valida en CI (INF-07).
# Sin -race: en algunos entornos Windows con mingw/gcc desalineado el race detector
# rompe con exit status 0xc0000139 sin relación con el código (probado con un módulo
# vacío). Necesita CGO + un gcc alineado con la imagen de Go, así que se retoma con
# -race dentro del container (o en CI, que corre Linux) cuando esté el Dockerfile
# de SCRUM-129 — acá en Windows no es confiable.
test-cover:
	go test ./... -coverprofile=coverage.out -covermode=atomic
	go tool cover -func=coverage.out

# -race necesita CGO + gcc; se corre dentro del container de build (Linux) en
# vez de en el host, así funciona igual en cualquier SO de quien lo ejecute y
# en CI.
test-race:
	docker run --rm -v "$(CURDIR)":/src -w /src golang:1.26-alpine sh -c \
		"apk add --no-cache gcc musl-dev >/dev/null && CGO_ENABLED=1 go test -race ./..."

lint:
	docker run --rm -v "$(CURDIR)":/src -w /src golangci/golangci-lint:$(GOLANGCI_LINT_VERSION) golangci-lint run --timeout=10m

docker-build:
	docker build -t discordia-chat:local .

compose-up:
	docker compose up --build

compose-down:
	docker compose down

# --- Targets required by the shared CI workflow (discordia-ci/go-service.yml) ---

# Security tooling is pinned: an analyser that updates itself turns an unrelated
# push red, and CI must run exactly what a developer can run locally.
GOLANGCI_LINT_VERSION := v2.9.0
GOSEC_VERSION         := v2.29.0
GOVULNCHECK_VERSION   := v1.3.0

# The assignment requires at least 70% coverage on backend services.
# CI overrides it with `make cover COVER_MIN=<n>`.
COVER_MIN ?= 70
# The race detector needs CGO + a gcc matching the Go toolchain, which breaks on
# some Windows hosts (see test-cover). CI runs on Linux; turn it off locally
# with `make cover RACE=`.
RACE ?= -race

# The contract's formatting check. The owner's golangci-lint config does not
# enable gofmt, so `lint` alone lets unformatted files through.
fmt-check:
	@unformatted=$$(gofmt -l . | grep -v '^$$' || true); \
		if [ -n "$$unformatted" ]; then echo "not gofmt'd:"; echo "$$unformatted"; exit 1; fi

build:
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/discordia-chat ./cmd/server

# -p 1 serialises the package test binaries: with -coverpkg and packages running
# in parallel the merged profile comes out incomplete and the total swings
# between runs on identical code. Coverage is measured over internal/ only:
# cmd/server is wiring with os.Exit and no logic worth gating.
# -count=1 bypasses the test result cache: its key includes the env vars a test
# reads but not whether Mongo is up, so a cached run full of skips could be
# replayed on a run that does have Mongo.
cover:
	go test -p 1 -count=1 $(RACE) -coverpkg=./internal/... -coverprofile=coverage.out ./...
	@total=$$(go tool cover -func=coverage.out | awk '/^total:/ {gsub(/%/,"",$$3); print $$3}'); \
		echo "total coverage: $$total% (minimum $(COVER_MIN)%)"; \
		awk -v got="$$total" -v min="$(COVER_MIN)" 'BEGIN { exit (got+0 >= min+0) ? 0 : 1 }' || \
		(echo "coverage below the required minimum" && exit 1)

tidy:
	go mod tidy

vuln:
	go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...

sast:
	go run github.com/securego/gosec/v2/cmd/gosec@$(GOSEC_VERSION) \
		-exclude-dir=.github -severity medium ./...
