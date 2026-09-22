package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// countingProjection es una bus.AuthorizationProjection que solo cuenta.
type countingProjection struct{ applied int }

func (p *countingProjection) ApplyChannelCreated(context.Context, domain.Channel, time.Time) (bool, error) {
	p.applied++
	return true, nil
}

func (p *countingProjection) ApplyChannelDeleted(context.Context, string, time.Time) (bool, error) {
	p.applied++
	return true, nil
}

func (p *countingProjection) ApplyMembership(context.Context, domain.Membership, time.Time) (bool, error) {
	p.applied++
	return true, nil
}

// El fixture commiteado tiene que pasar entero por el consumer real: si el
// JSON y el contrato de payloads se desalinean, este test lo marca antes
// que un envío rechazado con CHANNEL_NOT_FOUND en desarrollo.
func TestCommittedFixture_EveryEventIsAppliedByTheProjection(t *testing.T) {
	events, err := loadFixture(filepath.Join("..", "..", "fixtures", "community-events.json"))
	require.NoError(t, err)
	require.NotEmpty(t, events)

	memBus := pubsubtest.New()
	proj := &countingProjection{}
	require.NoError(t, bus.SubscribeCommunityProjection(context.Background(), memBus, "chat.community-projection", proj, discardLogger))

	require.NoError(t, publishFixture(context.Background(), memBus, events, discardLogger))

	assert.Equal(t, len(events), proj.applied)
	assert.Empty(t, memBus.DeadLettered())
	// Además de los del fixture, el bus tiene los relevos
	// chat.membership.changed que publica la proyección por cada member.*.
	for _, event := range memBus.Published() {
		if strings.HasPrefix(event.EventType, "community.") {
			assert.Equal(t, "community", event.Producer)
		}
	}
}

func TestLoadFixture_Errors(t *testing.T) {
	_, err := loadFixture(filepath.Join(t.TempDir(), "no-existe.json"))
	assert.Error(t, err)

	bad := filepath.Join(t.TempDir(), "bad.json")
	require.NoError(t, os.WriteFile(bad, []byte(`{"no": "es una lista"}`), 0o600))
	_, err = loadFixture(bad)
	assert.Error(t, err)
}

func TestPublishFixture_InvalidEventStopsWithError(t *testing.T) {
	memBus := pubsubtest.New()
	events := []fixtureEvent{
		{EventType: bus.EventMemberJoined, Data: json.RawMessage(`["no es un objeto"]`)},
	}

	err := publishFixture(context.Background(), memBus, events, discardLogger)

	assert.Error(t, err)
	assert.Empty(t, memBus.Published())
}
