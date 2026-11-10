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

var deletedAt = time.Date(2026, 11, 10, 15, 30, 0, 123_000_000, time.UTC)

func sampleDeletion() bus.MessageDeleted {
	return bus.MessageDeleted{MessageID: editedMessageID, ChannelID: channelID, ServerID: serverID, DeletedAt: deletedAt}
}

func TestPublisher_PublishesMessageDeletedEnvelope(t *testing.T) {
	memBus := pubsubtest.New()

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageDeleted(context.Background(), sampleDeletion(), testCorrelationID))

	published := memBus.PublishedOf(bus.EventMessageDeleted)
	require.Len(t, published, 1)
	assert.Equal(t, "chat.message.deleted", published[0].EventType, "the name comes from the event catalogue")
	assert.Equal(t, testCorrelationID, published[0].CorrelationID)
	assert.True(t, published[0].OccurredAt.Equal(deletedAt), "got occurredAt = %v, want the delete time", published[0].OccurredAt)
	var data map[string]any
	require.NoError(t, json.Unmarshal(published[0].Data, &data))
	assert.NotContains(t, data, "content", "the text of a deleted message never leaves chat again")
	assert.Equal(t, editedMessageID, data["messageId"])
}

func TestPublisher_MessageDeleted_ReturnsTheBrokerError(t *testing.T) {
	err := bus.NewPublisher(failingBus{}).PublishMessageDeleted(context.Background(), sampleDeletion(), testCorrelationID)

	assert.ErrorIs(t, err, errBrokerDown)
}

func TestMessageDeletedConsumer_BroadcastsTheFrameToTheServer(t *testing.T) {
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeMessageDeleted(context.Background(), memBus, out, discardLogger))

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageDeleted(context.Background(), sampleDeletion(), testCorrelationID))

	calls := out.snapshot()
	require.Len(t, calls, 1)
	assert.Equal(t, serverID, calls[0].serverID)
	assert.JSONEq(t, `{
		"type": "message.deleted",
		"messageId": "`+editedMessageID+`",
		"channelId": "`+channelID+`",
		"serverId": "`+serverID+`",
		"deletedAt": "2026-11-10T15:30:00.123Z"
	}`, string(calls[0].payload))
}

func TestMessageDeletedConsumer_IgnoresOtherEvents(t *testing.T) {
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeMessageDeleted(context.Background(), memBus, out, discardLogger))

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageUpdated(context.Background(), sampleUpdate(), testCorrelationID))

	assert.Empty(t, out.snapshot(), "an edit is not a delete")
}

func TestMessageDeletedConsumer_IncompletePayloadIsDeadLettered(t *testing.T) {
	cases := map[string]map[string]any{
		"sin serverId":  {"messageId": editedMessageID, "channelId": channelID},
		"sin channelId": {"messageId": editedMessageID, "serverId": serverID},
		"sin messageId": {"channelId": channelID, "serverId": serverID},
		"fecha rota":    {"messageId": editedMessageID, "channelId": channelID, "serverId": serverID, "deletedAt": "ayer"},
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			memBus := pubsubtest.New()
			out := &recorder{}
			require.NoError(t, bus.SubscribeMessageDeleted(context.Background(), memBus, out, discardLogger))

			event, err := pubsub.NewEnvelope(bus.EventMessageDeleted, "chat", data)
			require.NoError(t, err)
			require.NoError(t, memBus.Publish(context.Background(), event))

			assert.Empty(t, out.snapshot())
			assert.Len(t, memBus.DeadLettered(), 1)
		})
	}
}
