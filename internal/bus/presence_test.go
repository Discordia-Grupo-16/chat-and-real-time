package bus_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/presence"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

const strangerID = "0f0f0f0f-0000-4000-8000-00000000000c"

var presenceAt = time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)

// membersHub es un hub con miembros conectados por servidor: BroadcastNotice
// entrega solo a los del servidor.
type membersHub struct {
	mu       sync.Mutex
	members  map[string][]string
	received map[string][]string
}

func (h *membersHub) BroadcastNotice(server string, payload []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, user := range h.members[server] {
		h.received[user] = append(h.received[user], string(payload))
	}
}

func subscribedPresence(t *testing.T, servers bus.MemberServersReader) (*pubsubtest.Bus, *membersHub) {
	t.Helper()
	memBus := pubsubtest.New()
	hub := &membersHub{
		members:  map[string][]string{serverID: {uiMemberID}, "another-server": {strangerID}},
		received: map[string][]string{},
	}
	require.NoError(t, bus.SubscribePresence(context.Background(), memBus, hub, servers, discardLogger))
	return memBus, hub
}

func TestPresence_ReachesOnlyTheMembersOfACommonServer(t *testing.T) {
	servers := &serversStub{servers: []string{serverID}}
	memBus, hub := subscribedPresence(t, servers)

	require.NoError(t, bus.NewPublisher(memBus).PublishPresenceChanged(context.Background(), userID, presence.StatusIdle, presenceAt))

	published := memBus.PublishedOf(bus.EventPresenceChanged)
	require.Len(t, published, 1)
	assert.Equal(t, "chat.presence.changed", published[0].EventType)
	assert.Equal(t, bus.Producer, published[0].Producer)
	assert.JSONEq(t, `{"userId":"`+userID+`","status":"idle","updatedAt":"2026-11-21T12:00:00Z"}`, string(published[0].Data))

	assert.Equal(t, []string{userID}, servers.asked)
	require.Len(t, hub.received[uiMemberID], 1)
	var frame realtime.PresenceFrame
	require.NoError(t, json.Unmarshal([]byte(hub.received[uiMemberID][0]), &frame))
	assert.Equal(t, realtime.PresenceFrame{Type: "presence", UserID: userID, Status: "idle", UpdatedAt: presenceAt}, frame)
	assert.Empty(t, hub.received[strangerID], "no comparte ningún servidor")
	assert.Empty(t, memBus.DeadLettered())
}

func TestPresence_BrokenPayloadsAreDeadLettered(t *testing.T) {
	for name, data := range map[string]bus.PresenceChanged{
		"userId que no es uuid": {UserID: "x", Status: presence.StatusOnline, UpdatedAt: presenceAt},
		"estado desconocido":    {UserID: userID, Status: "busy", UpdatedAt: presenceAt},
		"sin updatedAt":         {UserID: userID, Status: presence.StatusOnline},
	} {
		t.Run(name, func(t *testing.T) {
			memBus, hub := subscribedPresence(t, &serversStub{servers: []string{serverID}})
			event, err := pubsub.NewEnvelope(bus.EventPresenceChanged, bus.Producer, data)
			require.NoError(t, err)

			require.NoError(t, memBus.Publish(context.Background(), event))

			assert.Len(t, memBus.DeadLettered(), 1)
			assert.Empty(t, hub.received)
		})
	}
}

func TestPresence_ReturnsTheBrokerErrors(t *testing.T) {
	ctx := context.Background()

	err := bus.NewPublisher(failingBus{}).PublishPresenceChanged(ctx, userID, presence.StatusOnline, presenceAt)
	assert.ErrorIs(t, err, errBrokerDown)
	err = bus.SubscribePresence(ctx, failingBus{}, &membersHub{}, &serversStub{}, discardLogger)
	assert.ErrorIs(t, err, errBrokerDown)
}

func TestPresence_ProjectionFailureDeliversNothing(t *testing.T) {
	memBus, hub := subscribedPresence(t, &serversStub{err: errors.New("mongo caído")})

	_ = bus.NewPublisher(memBus).PublishPresenceChanged(context.Background(), userID, presence.StatusOnline, presenceAt)

	assert.Empty(t, hub.received)
}
