// Command community-fixture publica al bus los eventos de community de un
// fixture, para alimentar la proyección de autorización de chat en
// desarrollo mientras community no los publique (SCRUM-137,
// PLAN-SPRINT-1 §6, contingencia "Franco no publica los eventos").
//
// Los eventos salen al broker real con producer "community", así que entran
// por la misma cola compartida y el mismo consumer que los verdaderos. Es
// solo para desarrollo: cuando community publique, esto se borra.
//
//	SERVICE_NAME=community-fixture RABBITMQ_URL=amqp://localhost:5672/ \
//	  go run ./cmd/community-fixture -file fixtures/community-events.json
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/Discordia-Grupo-16/pubsub"
)

// fixtureEvent es una entrada del fixture: el eventType y el `data` tal
// cual los publicaría community (payloads de
// discordia-docs/arquitectura/eventos.md).
type fixtureEvent struct {
	EventType string          `json:"eventType"`
	Data      json.RawMessage `json:"data"`
}

func main() {
	file := flag.String("file", "fixtures/community-events.json", "fixture con los eventos a publicar, en orden")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(*file, logger); err != nil {
		logger.Error("community fixture failed", "error", err)
		os.Exit(1)
	}
}

func run(file string, logger *slog.Logger) error {
	events, err := loadFixture(file)
	if err != nil {
		return err
	}

	cfg, err := pubsub.LoadConfig()
	if err != nil {
		return fmt.Errorf("load pubsub config: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := pubsub.Connect(ctx, cfg, pubsub.WithLogger(logger))
	if err != nil {
		return fmt.Errorf("connect to bus: %w", err)
	}
	defer func() { _ = client.Close() }()

	return publishFixture(ctx, client, events, logger)
}

func loadFixture(file string) ([]fixtureEvent, error) {
	raw, err := os.ReadFile(file) // #nosec G304 -- herramienta de desarrollo, el path lo pasa quien la corre
	if err != nil {
		return nil, fmt.Errorf("read fixture: %w", err)
	}
	var events []fixtureEvent
	if err := json.Unmarshal(raw, &events); err != nil {
		return nil, fmt.Errorf("parse fixture %s: %w", file, err)
	}
	return events, nil
}

// publishFixture publica events en orden, como community: cada uno con su
// propio eventId y occurredAt de ahora.
func publishFixture(ctx context.Context, bus pubsub.Bus, events []fixtureEvent, logger *slog.Logger) error {
	for i, ev := range events {
		event, err := pubsub.NewEnvelope(ev.EventType, "community", ev.Data)
		if err != nil {
			return fmt.Errorf("event %d (%s): %w", i, ev.EventType, err)
		}
		if err := bus.Publish(ctx, event); err != nil {
			return fmt.Errorf("publish event %d (%s): %w", i, ev.EventType, err)
		}
		logger.Info("published", "eventType", event.EventType, "eventId", event.EventID, "data", string(ev.Data))
	}
	return nil
}
