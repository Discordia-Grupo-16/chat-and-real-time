package bus_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

const (
	channelID = "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a01"
	serverID  = "0b9a3f57-2a71-4c1e-8f2a-7c1d4b2e9c10"
	authorID  = "a3d5f8e2-9b0c-4f4e-b1a7-5d2c8e6f3b44"

	testCorrelationID = "f2d1c6a4-5b8e-4f7a-9c3d-1e0a2b4c6d8e"
)

var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

func sampleMessage() bus.MessageSent {
	return bus.MessageSent{
		MessageID:       "d4c7b1a2-3e5f-4a6b-8c9d-0e1f2a3b4c5d",
		ChannelID:       channelID,
		ServerID:        serverID,
		AuthorID:        authorID,
		Content:         "hola",
		CreatedAt:       time.Date(2026, 9, 18, 15, 4, 5, 0, time.UTC),
		ClientMessageID: "c1c2c3c4-d1d2-4e3e-8f4f-a5a6b7b8c9c0",
	}
}

// recorder es un Broadcaster y un UserSender que anota lo que le llega.
type recorder struct {
	mu    sync.Mutex
	calls []call
	users []userCall
}

type userCall struct {
	userID  string
	payload []byte
}

func (r *recorder) SendToUser(userID string, payload []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.users = append(r.users, userCall{userID: userID, payload: payload})
}

func (r *recorder) userSnapshot() []userCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]userCall(nil), r.users...)
}

type call struct {
	serverID string
	payload  []byte
}

func (r *recorder) Broadcast(serverID string, payload []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, call{serverID: serverID, payload: payload})
}

func (r *recorder) snapshot() []call {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]call(nil), r.calls...)
}

func TestPublisher_PublishesMessageSentEnvelope(t *testing.T) {
	memBus := pubsubtest.New()

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))

	published := memBus.Published()
	require.Len(t, published, 1)
	event := published[0]

	assert.Equal(t, "chat.message.sent", event.EventType)
	assert.Equal(t, "chat", event.Producer)
	assert.Equal(t, testCorrelationID, event.CorrelationID, "el correlationId del gateway se propaga tal cual")
	assert.True(t, event.OccurredAt.Equal(sampleMessage().CreatedAt), "occurredAt es cuándo se creó el mensaje, no cuándo se publicó")

	var data bus.MessageSent
	require.NoError(t, event.UnmarshalData(&data))
	assert.Equal(t, sampleMessage(), data)
}

func TestPublisher_WithoutCorrelationID_GeneratesOne(t *testing.T) {
	memBus := pubsubtest.New()

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), sampleMessage(), ""))

	require.Len(t, memBus.Published(), 1)
	assert.NotEmpty(t, memBus.Published()[0].CorrelationID)
}

func TestPublisher_PublishFailureIsReturned(t *testing.T) {
	err := bus.NewPublisher(failingBus{}).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID)

	require.Error(t, err)
	assert.ErrorIs(t, err, errBrokerDown)
}

func TestSubscribeMessageSent_SubscribeFailureIsReturned(t *testing.T) {
	err := bus.SubscribeMessageSent(context.Background(), failingBus{}, &recorder{}, discardLogger)

	require.Error(t, err)
	assert.ErrorIs(t, err, errBrokerDown)
}

func TestConsumer_ForwardsMessageCreatedFrameToChannel(t *testing.T) {
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeMessageSent(context.Background(), memBus, out, discardLogger))

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))

	calls := out.snapshot()
	require.Len(t, calls, 1)
	assert.Equal(t, serverID, calls[0].serverID, "el broadcast va por servidor, no por canal")

	var frame map[string]any
	require.NoError(t, json.Unmarshal(calls[0].payload, &frame))
	assert.Equal(t, map[string]any{
		"type":            "message.created",
		"messageId":       "d4c7b1a2-3e5f-4a6b-8c9d-0e1f2a3b4c5d",
		"channelId":       channelID,
		"serverId":        serverID,
		"authorId":        authorID,
		"content":         "hola",
		"createdAt":       "2026-09-18T15:04:05Z",
		"clientMessageId": "c1c2c3c4-d1d2-4e3e-8f4f-a5a6b7b8c9c0",
		"mentions":        map[string]any{"userIds": []any{}, "roleIds": []any{}, "everyone": false},
	}, frame, "an event from before SCRUM-47 has no mentions: the frame still carries [] and never null")
	assert.Empty(t, memBus.DeadLettered())
}

func TestConsumer_LogsCorrelationIDOfTheFannedOutMessage(t *testing.T) {
	var logs strings.Builder
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	memBus := pubsubtest.New()
	require.NoError(t, bus.SubscribeMessageSent(context.Background(), memBus, &recorder{}, logger))

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))

	assert.Contains(t, logs.String(), `"correlationId":"`+testCorrelationID+`"`,
		"sin esto, el correlationId no se puede seguir hasta la segunda instancia con LOG_LEVEL=info")
}

func TestConsumer_IgnoresOtherEvents(t *testing.T) {
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeMessageSent(context.Background(), memBus, out, discardLogger))

	event, err := pubsub.NewEnvelope("community.channel.created", "community", map[string]string{"channelId": channelID})
	require.NoError(t, err)
	require.NoError(t, memBus.Publish(context.Background(), event))

	assert.Empty(t, out.snapshot())
}

func TestConsumer_MalformedPayloadIsDeadLetteredNotBroadcast(t *testing.T) {
	memBus := pubsubtest.New()
	out := &recorder{}
	require.NoError(t, bus.SubscribeMessageSent(context.Background(), memBus, out, discardLogger))

	// data es un objeto JSON válido para el sobre pero no un MessageSent:
	// createdAt no es una fecha.
	event, err := pubsub.NewEnvelope(bus.EventMessageSent, "chat", map[string]any{
		"channelId": channelID,
		"createdAt": "no-es-una-fecha",
	})
	require.NoError(t, err)
	require.NoError(t, memBus.Publish(context.Background(), event))

	assert.Empty(t, out.snapshot())
	assert.Len(t, memBus.DeadLettered(), 1)
}

func TestConsumer_PayloadWithoutChannelOrServerIsDeadLettered(t *testing.T) {
	cases := map[string]map[string]any{
		"sin channelId": {"serverId": serverID, "content": "hola"},
		"sin serverId":  {"channelId": channelID, "content": "hola"},
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			memBus := pubsubtest.New()
			out := &recorder{}
			require.NoError(t, bus.SubscribeMessageSent(context.Background(), memBus, out, discardLogger))

			event, err := pubsub.NewEnvelope(bus.EventMessageSent, "chat", data)
			require.NoError(t, err)
			require.NoError(t, memBus.Publish(context.Background(), event))

			assert.Empty(t, out.snapshot())
			assert.Len(t, memBus.DeadLettered(), 1)
		})
	}
}

// TestFanOut_MessageReachesClientsOnEveryInstance es el criterio de éxito
// del sprint a nivel de esta historia: un mensaje publicado por una
// instancia le llega a los clientes conectados a OTRA. Corre sobre el bus en
// memoria, que reproduce la semántica de reparto de RabbitMQ; la misma
// aserción contra un broker real está en integration_test.go.
func TestFanOut_MessageReachesClientsOnEveryInstance(t *testing.T) {
	memBus := pubsubtest.New()

	instanceA := newInstance(t, memBus)
	instanceB := newInstance(t, memBus)

	clientOnA := instanceA.connectSubscribed(t, serverID)
	clientOnB := instanceB.connectSubscribed(t, serverID)

	// Publica la instancia A, como si su cliente hubiera mandado el mensaje.
	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))

	assert.Equal(t, "hola", readFrame(t, clientOnA)["content"])
	assert.Equal(t, "hola", readFrame(t, clientOnB)["content"], "el cliente de la otra instancia también lo tiene que recibir")
}

func TestFanOut_OnlyClientsSubscribedToTheServerReceive(t *testing.T) {
	memBus := pubsubtest.New()
	instance := newInstance(t, memBus)

	subscribed := instance.connectSubscribed(t, serverID)
	other := instance.connectSubscribed(t, "otro-servidor")

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))

	assert.Equal(t, "hola", readFrame(t, subscribed)["content"])
	_ = other.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, _, err := other.ReadMessage()
	assert.Error(t, err, "un cliente de otro servidor no debería recibir nada")
}

// instance simula una réplica de chat: su propio hub, su servidor WebSocket
// y su propio consumer sobre el bus compartido.
type instance struct {
	hub   *realtime.Hub
	wsURL string
	conns <-chan *realtime.Conn
}

func newInstance(t *testing.T, memBus pubsub.Bus) *instance {
	t.Helper()

	hub := realtime.NewHub()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go hub.Run(ctx)

	conns := make(chan *realtime.Conn, 8)
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		// Como el gateway: la identidad llega en X-User-Id.
		conn := realtime.NewConn(hub, ws, realtime.WithUserID(r.Header.Get("X-User-Id")))
		conns <- conn
		go conn.Serve()
	}))
	t.Cleanup(srv.Close)

	require.NoError(t, bus.SubscribeMessageSent(ctx, memBus, hub, discardLogger))

	return &instance{hub: hub, wsURL: "ws" + strings.TrimPrefix(srv.URL, "http"), conns: conns}
}

func (i *instance) connectSubscribed(t *testing.T, serverID string) *websocket.Conn {
	t.Helper()

	client := i.dial(t, nil)
	i.hub.Subscribe(serverID, <-i.conns)
	return client
}

// connectSubscribedToNotices abre un cliente suscripto solo a los avisos de
// serverID, como un miembro sin VIEW_CHANNEL (ADR-0019).
func (i *instance) connectSubscribedToNotices(t *testing.T, serverID string) *websocket.Conn {
	t.Helper()

	client := i.dial(t, nil)
	i.hub.SubscribeNotices(serverID, <-i.conns)
	return client
}

// connectAs abre un cliente como userID, sin suscribirlo a nada, y espera a
// que el hub lo tenga registrado.
func (i *instance) connectAs(t *testing.T, userID string) *websocket.Conn {
	t.Helper()

	client := i.dial(t, http.Header{"X-User-Id": []string{userID}})
	<-i.conns
	require.Eventually(t, func() bool { return i.hub.HasUser(userID) }, 2*time.Second, 10*time.Millisecond)
	return client
}

func (i *instance) dial(t *testing.T, header http.Header) *websocket.Conn {
	t.Helper()

	client, resp, err := websocket.DefaultDialer.Dial(i.wsURL, header)
	if resp != nil {
		defer func() { _ = resp.Body.Close() }()
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func readFrame(t *testing.T, client *websocket.Conn) map[string]any {
	t.Helper()

	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := client.ReadMessage()
	require.NoError(t, err)

	var frame map[string]any
	require.NoError(t, json.Unmarshal(payload, &frame))
	return frame
}
