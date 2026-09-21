.PHONY: test test-integration test-cover test-race lint docker-build compose-up compose-down fixture-community

test:
	go test ./...

# Tests de integración contra un RabbitMQ real (docker compose up -d rabbitmq);
# sin broker se saltan solos.
test-integration:
	go test ./internal/bus/ -run Integration -count=1 -v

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
	docker run --rm -v "$(CURDIR)":/src -w /src golang:1.23.2-alpine sh -c \
		"apk add --no-cache gcc musl-dev >/dev/null && CGO_ENABLED=1 go test -race ./..."

lint:
	docker run --rm -v "$(CURDIR)":/src -w /src golangci/golangci-lint:v1.61 golangci-lint run

docker-build:
	docker build -t discordia-chat:local .

compose-up:
	docker compose up --build

compose-down:
	docker compose down

# Contingencia de SCRUM-137 mientras community no publique sus eventos:
# publica al bus el fixture de canales y membresías para que la proyección de
# autorización tenga datos. Necesita RabbitMQ levantado (docker compose up -d
# rabbitmq) y un chat corriendo para consumirlos.
fixture-community:
	SERVICE_NAME=community-fixture go run ./cmd/community-fixture -file fixtures/community-events.json
