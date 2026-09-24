# Versiones de las herramientas de análisis, pinneadas a propósito
# (docs/arquitectura/contrato-ci.md): un analizador que se actualiza solo
# pone en rojo un push que no tiene nada que ver con el código.
GOVULNCHECK_VERSION := v1.3.0
GOSEC_VERSION := v2.29.0

# Umbral de cobertura del DoD. Se puede pisar por línea de comandos:
# `make cover COVER_MIN=80`.
COVER_MIN ?= 70

.PHONY: test test-integration test-cover test-race lint build cover tidy vuln sast docker-build compose-up compose-down

test:
	go test ./...

# Tests de integración contra Mongo y RabbitMQ reales (docker compose up -d
# chat-mongo rabbitmq); sin ellos se saltan solos (SkipIfProviderIsNotHealthy
# / dial manual). internal/integration levanta además dos instancias
# completas del servicio con testcontainers (SCRUM-138): necesita Docker
# corriendo, no un broker ya levantado.
test-integration:
	go test ./... -run Integration -count=1 -v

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
	docker run --rm -v "$(CURDIR)":/src -w /src golang:1.25-alpine sh -c \
		"apk add --no-cache gcc musl-dev >/dev/null && CGO_ENABLED=1 go test -race ./..."

lint:
	docker run --rm -v "$(CURDIR)":/src -w /src golangci/golangci-lint:v1.61 golangci-lint run

build:
	go build -trimpath -ldflags="-s -w" -o bin/discordia-chat ./cmd/server

# Target de CI (docs/arquitectura/contrato-ci.md): corre los tests y hace el
# gate de cobertura, `-p 1` serializa los binarios de test. Con -coverpkg y
# los paquetes en paralelo el profile mergeado sale incompleto y el total
# oscila entre corridas sobre el mismo código (se observó 72% y 89%
# alternándose) — un gate que titila es peor que no tener gate.
cover:
	go test ./... -p 1 -coverprofile=coverage.out -covermode=atomic
	go tool cover -func=coverage.out
	@total=$$(go tool cover -func=coverage.out | tail -1 | awk '{print $$3}' | tr -d '%'); \
	awk -v t="$$total" -v min="$(COVER_MIN)" 'BEGIN { \
		if (t+0 < min+0) { printf "cobertura %.1f%% por debajo del minimo %s%%\n", t, min; exit 1 } \
		printf "cobertura %.1f%% (minimo %s%%)\n", t, min \
	}'

tidy:
	go mod tidy

vuln:
	go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...

sast:
	go run github.com/securego/gosec/v2/cmd/gosec@$(GOSEC_VERSION) ./...

docker-build:
	docker build -t discordia-chat:local .

compose-up:
	docker compose up --build

compose-down:
	docker compose down
