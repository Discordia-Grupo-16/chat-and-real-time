package bus_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

const (
	mentionedB = "bbbbbbbb-0000-4000-8000-0000000000b1"
	mentionedC = "cccccccc-0000-4000-8000-0000000000c1"
	roleMods   = "dddddddd-0000-4000-8000-0000000000d1"
)

func mentioningMessage(m realtime.Mentions, notify []string) bus.MessageSent {
	msg := sampleMessage()
	msg.Mentions = m
	msg.MentionedUserIDs = notify
	return msg
}

func publishSent(t *testing.T, msg bus.MessageSent) (*recorder, *pubsubtest.Bus) {
	t.Helper()
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeMessageSent(context.Background(), memBus, out, discardLogger))
	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), msg, testCorrelationID))
	return out, memBus
}

func decode(t *testing.T, payload []byte) map[string]any {
	t.Helper()
	var frame map[string]any
	require.NoError(t, json.Unmarshal(payload, &frame))
	return frame
}

func TestMentionConsumer_DirectMention_GoesToEachMentionedUserAndNotToTheServer(t *testing.T) { // CA1
	msg := mentioningMessage(realtime.Mentions{UserIDs: []string{mentionedB}, RoleIDs: []string{}}, []string{mentionedB})

	out, memBus := publishSent(t, msg)

	users := out.userSnapshot()
	require.Len(t, users, 1)
	assert.Equal(t, mentionedB, users[0].userID)
	assert.Equal(t, map[string]any{
		"type":      "mention",
		"messageId": msg.MessageID,
		"channelId": channelID,
		"serverId":  serverID,
		"authorId":  authorID,
		"createdAt": "2026-09-18T15:04:05Z",
	}, decode(t, users[0].payload), "the mention carries ids only: the client already has the message")
	assert.Len(t, out.snapshot(), 1, "only the message.created goes to the server, not the mention")
	assert.Empty(t, memBus.DeadLettered())
}

func TestMentionConsumer_RoleMembers_AreNotifiedOneByOne(t *testing.T) { // CA2
	msg := mentioningMessage(realtime.Mentions{UserIDs: []string{}, RoleIDs: []string{roleMods}},
		[]string{mentionedB, mentionedC})

	out, _ := publishSent(t, msg)

	users := out.userSnapshot()
	require.Len(t, users, 2)
	assert.Equal(t, []string{mentionedB, mentionedC}, []string{users[0].userID, users[1].userID})
	assert.Len(t, out.snapshot(), 1)
}

func TestMentionConsumer_Everyone_GoesByServerBroadcastAndToNoOneInParticular(t *testing.T) { // CA3
	msg := mentioningMessage(realtime.Mentions{UserIDs: []string{}, RoleIDs: []string{}, Everyone: true}, []string{})

	out, _ := publishSent(t, msg)

	calls := out.snapshot()
	require.Len(t, calls, 2, "the message.created and then the mention, both to the server")
	assert.Equal(t, "message.created", decode(t, calls[0].payload)["type"])
	assert.Equal(t, "mention", decode(t, calls[1].payload)["type"], "the mention goes after the message, so the client already has it")
	assert.Equal(t, serverID, calls[1].serverID)
	assert.Empty(t, out.userSnapshot(), "@everyone is not listed user by user")
}

func TestMentionConsumer_Everyone_IgnoresTheListOfUsers(t *testing.T) {
	msg := mentioningMessage(realtime.Mentions{UserIDs: []string{mentionedB}, RoleIDs: []string{}, Everyone: true}, []string{mentionedB})

	out, _ := publishSent(t, msg)

	assert.Empty(t, out.userSnapshot(), "with everyone the server broadcast already reaches the user: sending both would notify twice")
	assert.Len(t, out.snapshot(), 2)
}

func TestMentionConsumer_WithoutMentions_OnlyTheMessageGoesOut(t *testing.T) {
	out, _ := publishSent(t, sampleMessage())

	assert.Len(t, out.snapshot(), 1)
	assert.Empty(t, out.userSnapshot())
}

func TestMentionConsumer_MentionedButNobodyToNotify_SendsNoMention(t *testing.T) {
	// Un rol que nadie tiene, o una mención al propio autor, quedan en
	// mentions pero no hay a quién avisar.
	msg := mentioningMessage(realtime.Mentions{UserIDs: []string{}, RoleIDs: []string{roleMods}}, []string{})

	out, _ := publishSent(t, msg)

	assert.Len(t, out.snapshot(), 1)
	assert.Empty(t, out.userSnapshot())
}

func TestMentionConsumer_MessageCreatedCarriesTheMentions(t *testing.T) {
	m := realtime.Mentions{UserIDs: []string{mentionedB}, RoleIDs: []string{roleMods}, Everyone: false}

	out, _ := publishSent(t, mentioningMessage(m, []string{mentionedB}))

	frame := decode(t, out.snapshot()[0].payload)
	assert.Equal(t, map[string]any{
		"userIds": []any{mentionedB}, "roleIds": []any{roleMods}, "everyone": false,
	}, frame["mentions"], "every client highlights the message with these")
}

func TestMentionConsumer_RepeatedEvent_SendsTheMentionAgain(t *testing.T) {
	// La idempotencia es del cliente, que cuenta messageId distintos (nota ¹⁶
	// del catálogo de eventos). El consumer no guarda estado.
	msg := mentioningMessage(realtime.Mentions{UserIDs: []string{mentionedB}, RoleIDs: []string{}}, []string{mentionedB})
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeMessageSent(context.Background(), memBus, out, discardLogger))
	publisher := bus.NewPublisher(memBus)

	require.NoError(t, publisher.PublishMessageSent(context.Background(), msg, testCorrelationID))
	require.NoError(t, publisher.PublishMessageSent(context.Background(), msg, testCorrelationID))

	users := out.userSnapshot()
	require.Len(t, users, 2)
	assert.Equal(t, decode(t, users[0].payload)["messageId"], decode(t, users[1].payload)["messageId"],
		"the same messageId twice: the client counts distinct ids")
}

func TestMessageUpdatedConsumer_CarriesTheMentionsAndNeverSendsAMention(t *testing.T) {
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeMessageUpdated(context.Background(), memBus, out, discardLogger))
	update := sampleUpdate()
	update.Mentions = realtime.Mentions{UserIDs: []string{mentionedB}, RoleIDs: []string{}, Everyone: true}

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageUpdated(context.Background(), update, testCorrelationID))

	calls := out.snapshot()
	require.Len(t, calls, 1, "an edit never sends a mention, not even with @everyone")
	assert.Equal(t, map[string]any{
		"userIds": []any{mentionedB}, "roleIds": []any{}, "everyone": true,
	}, decode(t, calls[0].payload)["mentions"])
	assert.Empty(t, out.userSnapshot())
}

func TestMentionConsumer_OldEventWithoutMentionFields_StillWorks(t *testing.T) {
	// Un chat.message.sent publicado antes de SCRUM-47, con otra versión de
	// chat corriendo en paralelo durante un deploy.
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeMessageSent(context.Background(), memBus, out, discardLogger))
	old := map[string]any{
		"messageId": "d4c7b1a2-3e5f-4a6b-8c9d-0e1f2a3b4c5d", "channelId": channelID, "serverId": serverID,
		"authorId": authorID, "content": "hola", "createdAt": "2026-09-18T15:04:05Z",
		"clientMessageId": "c1c2c3c4-d1d2-4e3e-8f4f-a5a6b7b8c9c0",
	}
	event, err := pubsub.NewEnvelope(bus.EventMessageSent, "chat", old)
	require.NoError(t, err)
	require.NoError(t, memBus.Publish(context.Background(), event))

	require.Len(t, out.snapshot(), 1)
	assert.Empty(t, memBus.DeadLettered())
	assert.Empty(t, out.userSnapshot())
}

func TestMentionConsumer_MentionThatCannotBeEncoded_StillSendsTheMessage(t *testing.T) {
	// Un aviso que no se puede armar no puede llevarse puesto el mensaje, que
	// ya está guardado: antes se armaba primero y un error cortaba los dos.
	memBus := pubsubtest.New()
	out := &recorder{}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	failing := func(bus.MessageSent) ([]byte, error) { return []byte(`{"type":"mention"`), errors.New("boom") }
	require.NoError(t, bus.SubscribeMessageSentWithMentionEncoder(context.Background(), memBus, out, logger, failing))
	msg := mentioningMessage(realtime.Mentions{UserIDs: []string{mentionedB}, RoleIDs: []string{}}, []string{mentionedB})

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), msg, testCorrelationID))

	calls := out.snapshot()
	require.Len(t, calls, 1, "the message.created goes out even if its mention cannot")
	assert.Equal(t, "message.created", decode(t, calls[0].payload)["type"])
	assert.Empty(t, out.userSnapshot(), "a mention that failed is not sent half built")
	assert.Empty(t, memBus.DeadLettered(), "retrying would send the message again")
	assert.Contains(t, logs.String(), "mention notification dropped")
	assert.Contains(t, logs.String(), msg.MessageID, "the log says which message lost its mention")
}
