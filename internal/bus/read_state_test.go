package bus_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

const readMessageID = "3c2b1a00-0000-4000-8000-000000000042"

var readAt = time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)

func sampleReadState() bus.ReadStateUpdated {
	return bus.ReadStateUpdated{
		UserID: userID,
		States: []realtime.ReadStateEntry{{
			ChannelID:         channelID,
			ServerID:          serverID,
			LastReadMessageID: readMessageID,
			LastReadAt:        readAt,
		}},
	}
}

// userSends es un bus.UserSender que anota a quién le entregan qué.
type userSends struct {
	mu    sync.Mutex
	users []string
	raw   []string
}

func (s *userSends) SendToUser(user string, payload []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.users = append(s.users, user)
	s.raw = append(s.raw, string(payload))
}

func TestPublisher_PublishesReadStateUpdatedEnvelope(t *testing.T) {
	memBus := pubsubtest.New()

	require.NoError(t, bus.NewPublisher(memBus).PublishReadStateUpdated(context.Background(), sampleReadState(), testCorrelationID))

	published := memBus.PublishedOf(bus.EventReadStateUpdated)
	require.Len(t, published, 1)
	assert.Equal(t, "chat.read-state.updated", published[0].EventType, "the name comes from the event catalogue")
	assert.Equal(t, bus.Producer, published[0].Producer)
	assert.Equal(t, testCorrelationID, published[0].CorrelationID)
	var data bus.ReadStateUpdated
	require.NoError(t, json.Unmarshal(published[0].Data, &data))
	assert.Equal(t, sampleReadState(), data)
}

func TestPublisher_ReadStateUpdated_ReturnsTheBrokerError(t *testing.T) {
	err := bus.NewPublisher(failingBus{}).PublishReadStateUpdated(context.Background(), sampleReadState(), testCorrelationID)

	assert.ErrorIs(t, err, errBrokerDown)
}

func TestSubscribeReadStates_ReturnsTheBrokerError(t *testing.T) {
	err := bus.SubscribeReadStates(context.Background(), failingBus{}, &userSends{}, discardLogger)

	assert.ErrorIs(t, err, errBrokerDown)
}

// Va al usuario y no al servidor: es de él solo, y que lo reciba otro miembro
// le contaría qué leyó. El frame lleva el dato porque chat es la fuente.
func TestReadStates_EventBecomesAFrameForThatUserWithTheData(t *testing.T) {
	memBus := pubsubtest.New()
	sends := &userSends{}
	require.NoError(t, bus.SubscribeReadStates(context.Background(), memBus, sends, discardLogger))

	require.NoError(t, bus.NewPublisher(memBus).PublishReadStateUpdated(context.Background(), sampleReadState(), testCorrelationID))

	require.Equal(t, []string{userID}, sends.users)
	assert.JSONEq(t, `{
		"type": "read-state.updated",
		"userId": "`+userID+`",
		"states": [{
			"channelId": "`+channelID+`",
			"serverId": "`+serverID+`",
			"lastReadMessageId": "`+readMessageID+`",
			"lastReadAt": "2026-11-05T12:00:00Z"
		}]
	}`, sends.raw[0])
	assert.Empty(t, memBus.DeadLettered())
}

// "Marcar todo" manda varios canales en un solo evento, y tiene que seguir
// siendo un solo frame.
func TestReadStates_ManyChannels_StayInASingleFrame(t *testing.T) {
	memBus := pubsubtest.New()
	sends := &userSends{}
	require.NoError(t, bus.SubscribeReadStates(context.Background(), memBus, sends, discardLogger))
	update := sampleReadState()
	second := update.States[0]
	second.ChannelID = "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a02"
	update.States = append(update.States, second)

	require.NoError(t, bus.NewPublisher(memBus).PublishReadStateUpdated(context.Background(), update, testCorrelationID))

	require.Len(t, sends.raw, 1)
	var frame realtime.ReadStateUpdatedFrame
	require.NoError(t, json.Unmarshal([]byte(sends.raw[0]), &frame))
	assert.Len(t, frame.States, 2)
}

func TestReadStates_InvalidPayload_IsDroppedWithoutRetriesAndSendsNothing(t *testing.T) {
	valid := sampleReadState().States[0]
	withState := func(change func(*realtime.ReadStateEntry)) bus.ReadStateUpdated {
		state := valid
		change(&state)
		return bus.ReadStateUpdated{UserID: userID, States: []realtime.ReadStateEntry{state}}
	}
	cases := map[string]any{
		"estados no es una lista": map[string]string{"userId": userID, "states": "texto"},
		"sin userId":              bus.ReadStateUpdated{States: []realtime.ReadStateEntry{valid}},
		"userId no es uuid":       bus.ReadStateUpdated{UserID: "no-es-uuid", States: []realtime.ReadStateEntry{valid}},
		"sin estados":             bus.ReadStateUpdated{UserID: userID},
		"estado sin canal":        withState(func(s *realtime.ReadStateEntry) { s.ChannelID = "" }),
		"estado sin servidor":     withState(func(s *realtime.ReadStateEntry) { s.ServerID = "" }),
		"estado sin mensaje":      withState(func(s *realtime.ReadStateEntry) { s.LastReadMessageID = "" }),
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			memBus := pubsubtest.New()
			memBus.MaxRetries = 3
			sends := &userSends{}
			require.NoError(t, bus.SubscribeReadStates(context.Background(), memBus, sends, discardLogger))
			event, err := pubsub.NewEnvelope(bus.EventReadStateUpdated, bus.Producer, data)
			require.NoError(t, err)

			require.NoError(t, memBus.Publish(context.Background(), event))

			assert.Empty(t, sends.raw, "an invalid event reaches nobody")
			assert.Len(t, memBus.DeadLettered(), 1)
		})
	}
}

// Es la cola por instancia, contra hubs de verdad: el usuario tiene un socket
// en cada instancia y cada una le entrega al suyo. Con una cola compartida solo
// uno de los dos lo recibiría, y con una sola instancia no se notaría.
func TestReadStates_EveryInstanceDeliversToItsOwnConnections(t *testing.T) {
	memBus := pubsubtest.New()
	instanceA := newInstance(t, memBus)
	instanceB := newInstance(t, memBus)
	for _, inst := range []*instance{instanceA, instanceB} {
		require.NoError(t, bus.SubscribeReadStates(context.Background(), memBus, inst.hub, discardLogger))
	}
	sessionA := instanceA.connectAs(t, userID)
	sessionB := instanceB.connectAs(t, userID)

	require.NoError(t, bus.NewPublisher(memBus).PublishReadStateUpdated(context.Background(), sampleReadState(), testCorrelationID))

	for _, got := range []string{readText(t, sessionA), readText(t, sessionB)} {
		var frame realtime.ReadStateUpdatedFrame
		require.NoError(t, json.Unmarshal([]byte(got), &frame))
		assert.Equal(t, realtime.FrameTypeReadStateUpdated, frame.Type)
		assert.Equal(t, sampleReadState().States, frame.States)
	}
}
