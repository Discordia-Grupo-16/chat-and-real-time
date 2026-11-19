package bus_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

const reactorID = "aaaaaaaa-0000-4000-8000-000000000049"

func sampleReactions() bus.MessageReactionsUpdated {
	return bus.MessageReactionsUpdated{
		MessageID: editedMessageID, ChannelID: channelID, ServerID: serverID,
		Reactions:        []realtime.Reaction{{Emoji: "👍", UserIDs: []string{reactorID}}},
		ReactionsVersion: 3,
	}
}

func TestPublisher_PublishesMessageReactionsUpdatedEnvelope(t *testing.T) {
	memBus := pubsubtest.New()

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageReactionsUpdated(context.Background(), sampleReactions(), testCorrelationID))

	published := memBus.PublishedOf(bus.EventMessageReactionsUpdated)
	require.Len(t, published, 1)
	assert.Equal(t, "chat.message.reactions-updated", published[0].EventType, "the name comes from the event catalogue")
	assert.Equal(t, testCorrelationID, published[0].CorrelationID)
	assert.JSONEq(t, `{
		"messageId": "`+editedMessageID+`",
		"channelId": "`+channelID+`",
		"serverId": "`+serverID+`",
		"reactions": [{"emoji": "👍", "userIds": ["`+reactorID+`"]}],
		"reactionsVersion": 3
	}`, string(published[0].Data), "the payload is the one in the event catalogue")
}

func TestPublisher_MessageReactionsUpdated_ReturnsTheBrokerError(t *testing.T) {
	err := bus.NewPublisher(failingBus{}).PublishMessageReactionsUpdated(context.Background(), sampleReactions(), testCorrelationID)

	assert.ErrorIs(t, err, errBrokerDown)
}

func TestMessageReactionsConsumer_BroadcastsTheFrameToTheServer(t *testing.T) {
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeMessageReactions(context.Background(), memBus, out, discardLogger))

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageReactionsUpdated(context.Background(), sampleReactions(), testCorrelationID))

	calls := out.snapshot()
	require.Len(t, calls, 1)
	assert.Equal(t, serverID, calls[0].serverID)
	assert.JSONEq(t, `{
		"type": "message.reactions",
		"messageId": "`+editedMessageID+`",
		"channelId": "`+channelID+`",
		"serverId": "`+serverID+`",
		"reactions": [{"emoji": "👍", "userIds": ["`+reactorID+`"]}],
		"reactionsVersion": 3
	}`, string(calls[0].payload))
}

func TestMessageReactionsConsumer_LastReactionRemovedSendsAnEmptyList(t *testing.T) {
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeMessageReactions(context.Background(), memBus, out, discardLogger))
	update := sampleReactions()
	update.Reactions = nil

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageReactionsUpdated(context.Background(), update, testCorrelationID))

	calls := out.snapshot()
	require.Len(t, calls, 1)
	var frame map[string]any
	require.NoError(t, json.Unmarshal(calls[0].payload, &frame))
	assert.Equal(t, []any{}, frame["reactions"], "the client gets [] and not null when the last reaction goes away")
}

func TestMessageReactionsConsumer_IgnoresOtherEvents(t *testing.T) {
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeMessageReactions(context.Background(), memBus, out, discardLogger))

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageUpdated(context.Background(), sampleUpdate(), testCorrelationID))

	assert.Empty(t, out.snapshot(), "an edit is not a reaction")
}

func TestMessageReactionsConsumer_IncompletePayloadIsDeadLettered(t *testing.T) {
	reactions := []map[string]any{{"emoji": "👍", "userIds": []string{reactorID}}}
	cases := map[string]map[string]any{
		"sin serverId":  {"messageId": editedMessageID, "channelId": channelID, "reactions": reactions, "reactionsVersion": 1},
		"sin channelId": {"messageId": editedMessageID, "serverId": serverID, "reactions": reactions, "reactionsVersion": 1},
		"sin messageId": {"channelId": channelID, "serverId": serverID, "reactions": reactions, "reactionsVersion": 1},
		"sin versión":   {"messageId": editedMessageID, "channelId": channelID, "serverId": serverID, "reactions": reactions},
		"versión rota":  {"messageId": editedMessageID, "channelId": channelID, "serverId": serverID, "reactionsVersion": "tres"},
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			memBus := pubsubtest.New()
			out := &recorder{}
			require.NoError(t, bus.SubscribeMessageReactions(context.Background(), memBus, out, discardLogger))

			event, err := pubsub.NewEnvelope(bus.EventMessageReactionsUpdated, "chat", data)
			require.NoError(t, err)
			require.NoError(t, memBus.Publish(context.Background(), event))

			assert.Empty(t, out.snapshot())
			assert.Len(t, memBus.DeadLettered(), 1, "retrying a broken payload does not fix it")
		})
	}
}

func TestMessageReactionsConsumer_EveryInstanceForwardsTheFrame(t *testing.T) {
	memBus := pubsubtest.New()
	first, second := &recorder{}, &recorder{}
	require.NoError(t, bus.SubscribeMessageReactions(context.Background(), memBus, first, discardLogger))
	require.NoError(t, bus.SubscribeMessageReactions(context.Background(), memBus, second, discardLogger))

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageReactionsUpdated(context.Background(), sampleReactions(), testCorrelationID))

	assert.Len(t, first.snapshot(), 1)
	assert.Len(t, second.snapshot(), 1,
		"with a shared queue only one instance would forward the reaction, and the clients of the other would never see it")
}
