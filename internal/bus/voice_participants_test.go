package bus_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

func sampleVoiceRoom(participants ...domain.VoiceParticipant) domain.VoiceRoom {
	return domain.VoiceRoom{
		ChannelID:    channelID,
		ServerID:     serverID,
		Participants: participants,
		SyncedAt:     time.Date(2026, 11, 3, 15, 4, 5, 123000000, time.UTC),
	}
}

func TestPublisher_PublishesVoiceParticipantsChangedEnvelope(t *testing.T) {
	memBus := pubsubtest.New()
	joinedAt := time.Date(2026, 11, 3, 15, 0, 0, 0, time.UTC)
	room := sampleVoiceRoom(domain.VoiceParticipant{UserID: authorID, JoinedAt: joinedAt})

	require.NoError(t, bus.NewPublisher(memBus).PublishVoiceParticipantsChanged(context.Background(), room, testCorrelationID))

	published := memBus.Published()
	require.Len(t, published, 1)
	event := published[0]
	assert.Equal(t, "chat.voice.participants-changed", event.EventType)
	assert.Equal(t, "chat", event.Producer)
	assert.Equal(t, testCorrelationID, event.CorrelationID)
	assert.True(t, event.OccurredAt.Equal(room.SyncedAt), "occurredAt is the snapshot's syncedAt, not the publish time")

	var data bus.VoiceParticipantsChanged
	require.NoError(t, event.UnmarshalData(&data))
	assert.Equal(t, bus.VoiceParticipantsChanged{
		ServerID:     serverID,
		ChannelID:    channelID,
		Participants: []bus.VoiceParticipant{{UserID: authorID, JoinedAt: joinedAt}},
		SyncedAt:     room.SyncedAt,
	}, data)
}

func TestPublisher_EmptyVoiceRoomIsPublishedAsAnEmptyArray(t *testing.T) {
	memBus := pubsubtest.New()

	require.NoError(t, bus.NewPublisher(memBus).PublishVoiceParticipantsChanged(context.Background(), sampleVoiceRoom(), testCorrelationID))

	require.Len(t, memBus.Published(), 1)
	assert.JSONEq(t,
		`{"serverId":"`+serverID+`","channelId":"`+channelID+`","participants":[],"syncedAt":"2026-11-03T15:04:05.123Z"}`,
		string(memBus.Published()[0].Data))
}

func TestPublisher_VoiceParticipantsChangedFailureIsReturned(t *testing.T) {
	err := bus.NewPublisher(failingBus{}).PublishVoiceParticipantsChanged(context.Background(), sampleVoiceRoom(), testCorrelationID)

	require.Error(t, err)
	assert.ErrorIs(t, err, errBrokerDown)
}

const otherUserID = "7e8f9a0b-1c2d-4e3f-8a4b-5c6d7e8f9a0b"

func TestConsumer_ForwardsVoiceParticipantsUpdatedFrameToTheServer(t *testing.T) {
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeVoiceParticipantsChanged(context.Background(), memBus, out, discardLogger))
	room := sampleVoiceRoom(
		domain.VoiceParticipant{UserID: authorID, JoinedAt: time.Date(2026, 11, 3, 15, 0, 0, 0, time.UTC)},
		domain.VoiceParticipant{UserID: otherUserID, JoinedAt: time.Date(2026, 11, 3, 15, 1, 30, 500000000, time.UTC)},
	)

	require.NoError(t, bus.NewPublisher(memBus).PublishVoiceParticipantsChanged(context.Background(), room, testCorrelationID))

	calls := out.snapshot()
	require.Len(t, calls, 1)
	assert.Equal(t, serverID, calls[0].serverID, "el broadcast va por servidor, no por canal")
	assert.JSONEq(t, `{
		"type": "voice-participants.updated",
		"serverId": "`+serverID+`",
		"channelId": "`+channelID+`",
		"participants": [
			{"userId": "`+authorID+`", "joinedAt": "2026-11-03T15:00:00Z"},
			{"userId": "`+otherUserID+`", "joinedAt": "2026-11-03T15:01:30.5Z"}
		],
		"syncedAt": "2026-11-03T15:04:05.123Z"
	}`, string(calls[0].payload))
	assert.Empty(t, memBus.DeadLettered())
}

func TestConsumer_EmptyVoiceRoomIsBroadcastToo(t *testing.T) {
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeVoiceParticipantsChanged(context.Background(), memBus, out, discardLogger))

	require.NoError(t, bus.NewPublisher(memBus).PublishVoiceParticipantsChanged(context.Background(), sampleVoiceRoom(), testCorrelationID))

	calls := out.snapshot()
	require.Len(t, calls, 1, "un canal que quedó vacío también hay que contarlo")
	assert.JSONEq(t, `{
		"type": "voice-participants.updated",
		"serverId": "`+serverID+`",
		"channelId": "`+channelID+`",
		"participants": [],
		"syncedAt": "2026-11-03T15:04:05.123Z"
	}`, string(calls[0].payload))
}

func TestConsumer_InvalidVoiceParticipantsPayloadIsDeadLetteredNotBroadcast(t *testing.T) {
	valid := func() map[string]any {
		return map[string]any{
			"serverId":     serverID,
			"channelId":    channelID,
			"participants": []any{},
			"syncedAt":     "2026-11-03T15:04:05.123Z",
		}
	}
	without := func(key string) map[string]any {
		data := valid()
		delete(data, key)
		return data
	}
	unparseable := valid()
	unparseable["syncedAt"] = "no-es-una-fecha"

	cases := map[string]map[string]any{
		"without serverId":     without("serverId"),
		"without channelId":    without("channelId"),
		"without participants": without("participants"),
		"without syncedAt":     without("syncedAt"),
		"unparseable":          unparseable,
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			memBus := pubsubtest.New()
			out := &recorder{}
			require.NoError(t, bus.SubscribeVoiceParticipantsChanged(context.Background(), memBus, out, discardLogger))

			event, err := pubsub.NewEnvelope(bus.EventVoiceParticipantsChanged, "chat", data)
			require.NoError(t, err)
			require.NoError(t, memBus.Publish(context.Background(), event))

			assert.Empty(t, out.snapshot())
			assert.Len(t, memBus.DeadLettered(), 1)
		})
	}
}

func TestSubscribeVoiceParticipantsChanged_SubscribeFailureIsReturned(t *testing.T) {
	err := bus.SubscribeVoiceParticipantsChanged(context.Background(), failingBus{}, &recorder{}, discardLogger)

	require.Error(t, err)
	assert.ErrorIs(t, err, errBrokerDown)
}

func TestConsumer_VoiceParticipantsIgnoresOtherEvents(t *testing.T) {
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeVoiceParticipantsChanged(context.Background(), memBus, out, discardLogger))

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))

	assert.Empty(t, out.snapshot())
}

func TestConsumer_LogsCorrelationIDOfTheFannedOutVoiceParticipants(t *testing.T) {
	var logs strings.Builder
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	memBus := pubsubtest.New()
	require.NoError(t, bus.SubscribeVoiceParticipantsChanged(context.Background(), memBus, &recorder{}, logger))

	require.NoError(t, bus.NewPublisher(memBus).PublishVoiceParticipantsChanged(context.Background(), sampleVoiceRoom(), testCorrelationID))

	assert.Contains(t, logs.String(), `"correlationId":"`+testCorrelationID+`"`)
}

// TestFanOut_VoiceParticipantsReachClientsOnEveryInstance es lo mismo que el
// de chat.message.sent: el webhook le llega a una instancia y el cliente que
// mira el servidor puede estar en otra.
func TestFanOut_VoiceParticipantsReachClientsOnEveryInstance(t *testing.T) {
	memBus := pubsubtest.New()
	instanceA := newInstance(t, memBus)
	instanceB := newInstance(t, memBus)
	// newInstance solo registra el consumer de mensajes: el de voz va aparte.
	require.NoError(t, bus.SubscribeVoiceParticipantsChanged(context.Background(), memBus, instanceA.hub, discardLogger))
	require.NoError(t, bus.SubscribeVoiceParticipantsChanged(context.Background(), memBus, instanceB.hub, discardLogger))
	clientOnA := instanceA.connectSubscribed(t, serverID)
	clientOnB := instanceB.connectSubscribed(t, serverID)
	room := sampleVoiceRoom(domain.VoiceParticipant{UserID: authorID, JoinedAt: time.Date(2026, 11, 3, 15, 0, 0, 0, time.UTC)})

	require.NoError(t, bus.NewPublisher(memBus).PublishVoiceParticipantsChanged(context.Background(), room, testCorrelationID))

	assert.Equal(t, "voice-participants.updated", readFrame(t, clientOnA)["type"])
	assert.Equal(t, "voice-participants.updated", readFrame(t, clientOnB)["type"], "el cliente de la otra instancia también lo tiene que recibir")
}
