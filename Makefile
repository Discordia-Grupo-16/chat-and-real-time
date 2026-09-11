.PHONY: test test-cover

test:
	go test ./...

# Cobertura con reporte por función; el umbral del 70% (DoD) se valida en CI (INF-07).
# Sin -race: en algunos entornos Windows con mingw/gcc desalineado el race detector
# rompe con exit status 0xc0000139 sin relación con el código (probado con un módulo
# vacío). CI corre en Linux y puede sumarlo aparte si hace falta.
test-cover:
	go test ./... -coverprofile=coverage.out -covermode=atomic
	go tool cover -func=coverage.out

# Lint, Dockerfile y docker-compose llegan con INF-09 (SCRUM-129).
