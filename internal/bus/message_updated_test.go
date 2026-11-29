package bus_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
)

const editedMessageID = "3c2b1a00-0000-4000-8000-000000000077"

var editedAt = time.Date(2026, 11, 9, 15, 30, 0, 123_000_000, time.UTC)

func sampleUpdate() bus.MessageUpdated {
	return bus.MessageUpdated{
		MessageID: editedMessageID,
		ChannelID: channelID,
		ServerID:  serverID,
		AuthorID:  authorID,
		Content:   "corregido",
		EditedAt:  editedAt,
	}
}

func TestPublisher_PublishesMessageUpdatedEnvelope(t *testing.T) {
	memBus := pubsubtest.New()

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageUpdated(context.Background(), sampleUpdate(), testCorrelationID))

	published := memBus.PublishedOf(bus.EventMessageUpdated)
	require.Len(t, published, 1)
	assert.Equal(t, "chat.message.updated", published[0].EventType, "the name comes from the event catalogue")
	assert.Equal(t, bus.Producer, published[0].Producer)
	assert.Equal(t, testCorrelationID, published[0].CorrelationID)
	assert.True(t, published[0].OccurredAt.Equal(editedAt), "got occurredAt = %v, want the edit time %v: it orders the events", published[0].OccurredAt, editedAt)
	var data bus.MessageUpdated
	require.NoError(t, json.Unmarshal(published[0].Data, &data))
	assert.Equal(t, sampleUpdate(), data)
}

func TestPublisher_MessageUpdated_ReturnsTheBrokerError(t *testing.T) {
	err := bus.NewPublisher(failingBus{}).PublishMessageUpdated(context.Background(), sampleUpdate(), testCorrelationID)

	assert.ErrorIs(t, err, errBrokerDown)
}

func TestMessageUpdatedConsumer_BroadcastsTheFrameToTheServer(t *testing.T) {
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeMessageUpdated(context.Background(), memBus, out, discardLogger))

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageUpdated(context.Background(), sampleUpdate(), testCorrelationID))

	calls := out.snapshot()
	require.Len(t, calls, 1)
	assert.Equal(t, serverID, calls[0].serverID, "the frame goes to the server's connections")
	assert.JSONEq(t, `{
		"type": "message.updated",
		"messageId": "`+editedMessageID+`",
		"channelId": "`+channelID+`",
		"serverId": "`+serverID+`",
		"authorId": "`+authorID+`",
		"content": "corregido",
		"editedAt": "2026-11-09T15:30:00.123Z",
		"mentions": {"userIds": [], "roleIds": [], "everyone": false}
	}`, string(calls[0].payload))
}

func TestMessageUpdatedConsumer_IgnoresOtherEvents(t *testing.T) {
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeMessageUpdated(context.Background(), memBus, out, discardLogger))

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))

	assert.Empty(t, out.snapshot(), "a new message is not an edit")
}

func TestMessageUpdatedConsumer_IncompletePayloadIsDeadLettered(t *testing.T) {
	cases := map[string]map[string]any{
		"sin serverId":  {"messageId": editedMessageID, "channelId": channelID, "editedAt": "2026-11-09T15:30:00Z"},
		"sin channelId": {"messageId": editedMessageID, "serverId": serverID, "editedAt": "2026-11-09T15:30:00Z"},
		"sin messageId": {"channelId": channelID, "serverId": serverID, "editedAt": "2026-11-09T15:30:00Z"},
		"sin editedAt":  {"messageId": editedMessageID, "channelId": channelID, "serverId": serverID},
		"editedAt roto": {"messageId": editedMessageID, "channelId": channelID, "serverId": serverID, "editedAt": "ayer"},
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			memBus := pubsubtest.New()
			out := &recorder{}
			require.NoError(t, bus.SubscribeMessageUpdated(context.Background(), memBus, out, discardLogger))

			event, err := pubsub.NewEnvelope(bus.EventMessageUpdated, "chat", data)
			require.NoError(t, err)
			require.NoError(t, memBus.Publish(context.Background(), event))

			assert.Empty(t, out.snapshot(), "an event nobody can place must not reach any client")
			assert.Len(t, memBus.DeadLettered(), 1)
		})
	}
}
