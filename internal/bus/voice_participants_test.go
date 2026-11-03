package bus_test

import (
	"context"
	"testing"
	"time"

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
