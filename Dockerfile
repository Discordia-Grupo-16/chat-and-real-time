# syntax=docker/dockerfile:1

# --- build ---
FROM golang:1.23.2-alpine AS build

WORKDIR /src

# Capa de dependencias separada del código: cachea mientras no cambie go.mod/go.sum.
COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/discordia-chat ./cmd/server

# --- runtime ---
FROM alpine:3.20 AS runtime

RUN apk add --no-cache ca-certificates wget && \
    addgroup -S discordia && adduser -S discordia -G discordia

WORKDIR /app
COPY --from=build /out/discordia-chat ./discordia-chat

USER discordia
EXPOSE 8080

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD wget -qO- http://localhost:8080/livez || exit 1

ENTRYPOINT ["./discordia-chat"]
