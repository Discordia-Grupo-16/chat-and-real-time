package transport_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

const testMaxMessageLength = 2000

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// syncBuffer es un bytes.Buffer con lock: el logger le escribe desde la
// goroutine de lectura de la conexión mientras el test lo lee desde la
// suya, y bytes.Buffer solo no tolera eso.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestWebSocket_MissingUserIDHeader_RejectsWithUnauthorized(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())

	srv := httptest.NewServer(transport.WebSocket(hub, nil, nil, discardLogger(), testMaxMessageLength, ""))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL) //nolint:noctx // test contra un httptest.Server local
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
}

func TestWebSocket_WithUserIDHeader_UpgradesSuccessfully(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())

	srv := httptest.NewServer(transport.WebSocket(hub, nil, nil, discardLogger(), testMaxMessageLength, ""))
	t.Cleanup(srv.Close)

	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	headers := http.Header{"X-User-Id": []string{"00000000-0000-4000-8000-000000000000"}}

	conn, resp, err := websocket.DefaultDialer.Dial(url, headers)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
}

func TestWebSocket_EmptyMessage_RejectedWithErrorFrame(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())

	srv := httptest.NewServer(transport.WebSocket(hub, nil, nil, discardLogger(), 5, ""))
	t.Cleanup(srv.Close)

	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	headers := http.Header{"X-User-Id": []string{"00000000-0000-4000-8000-000000000000"}}
	conn, resp, err := websocket.DefaultDialer.Dial(url, headers)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	defer func() { _ = resp.Body.Close() }()

	send, err := json.Marshal(realtime.MessageSendFrame{
		Type:            realtime.FrameTypeMessageSend,
		ChannelID:       "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a01",
		Content:         "",
		ClientMessageID: "c1c2c3c4-d1d2-4e3e-8f4f-a5a6b7b8c9c0",
	})
	require.NoError(t, err)
	require.NoError(t, conn.WriteMessage(websocket.TextMessage, send))

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := conn.ReadMessage()
	require.NoError(t, err)

	var frame realtime.ErrorFrame
	require.NoError(t, json.Unmarshal(payload, &frame))
	assert.Equal(t, realtime.ErrorCodeEmptyMessage, frame.Error.Code)
}

func TestWebSocket_ValidMessage_IsPersistedAndAcked(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())

	store := newMemStore()
	memBus := pubsubtest.New()
	handler := transport.NewMessageSendHandler(memberOfTestChannel(), store, bus.NewPublisher(memBus), discardLogger())

	srv := httptest.NewServer(transport.WebSocket(hub, nil, handler, discardLogger(), testMaxMessageLength, ""))
	t.Cleanup(srv.Close)

	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	headers := http.Header{"X-User-Id": []string{testUserID}}
	conn, resp, err := websocket.DefaultDialer.Dial(url, headers)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	defer func() { _ = resp.Body.Close() }()

	send, err := json.Marshal(sendFrame("hola"))
	require.NoError(t, err)
	require.NoError(t, conn.WriteMessage(websocket.TextMessage, send))

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := conn.ReadMessage()
	require.NoError(t, err)

	var ack realtime.MessageAckFrame
	require.NoError(t, json.Unmarshal(payload, &ack))
	assert.Equal(t, realtime.FrameTypeMessageAck, ack.Type)
	assert.Equal(t, testClientMessageID, ack.ClientMessageID)

	stored := store.all()
	require.Len(t, stored, 1)
	assert.Equal(t, stored[0].ID, ack.MessageID)
	assert.Equal(t, testUserID, stored[0].AuthorID, "el autor sale del X-User-Id del gateway")
	// El ack sale antes que el publish, así que el evento puede no estar
	// todavía cuando el cliente ya leyó el ack.
	assert.Eventually(t, func() bool {
		return len(memBus.PublishedOf(bus.EventMessageSent)) == 1
	}, 2*time.Second, 10*time.Millisecond)
}

func TestWebSocket_ContentOverConfiguredLimit_RejectedWithMaxLengthInDetails(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())

	srv := httptest.NewServer(transport.WebSocket(hub, nil, nil, discardLogger(), 5, ""))
	t.Cleanup(srv.Close)

	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	headers := http.Header{"X-User-Id": []string{"00000000-0000-4000-8000-000000000000"}}
	conn, resp, err := websocket.DefaultDialer.Dial(url, headers)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	defer func() { _ = resp.Body.Close() }()

	send, err := json.Marshal(realtime.MessageSendFrame{
		Type:            realtime.FrameTypeMessageSend,
		ChannelID:       "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a01",
		Content:         "123456",
		ClientMessageID: "c1c2c3c4-d1d2-4e3e-8f4f-a5a6b7b8c9c0",
	})
	require.NoError(t, err)
	require.NoError(t, conn.WriteMessage(websocket.TextMessage, send))

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := conn.ReadMessage()
	require.NoError(t, err)

	var frame realtime.ErrorFrame
	require.NoError(t, json.Unmarshal(payload, &frame))
	assert.Equal(t, realtime.ErrorCodeMessageTooLong, frame.Error.Code)
	require.NotNil(t, frame.Error.Details)
	assert.Equal(t, 5, frame.Error.Details.MaxLength)
}

func TestWebSocket_CorrelationIDHeader_IsLoggedOnConnect(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())

	logs := &syncBuffer{}
	srv := httptest.NewServer(transport.WebSocket(hub, nil, nil,
		slog.New(slog.NewTextHandler(logs, nil)), testMaxMessageLength, ""))
	t.Cleanup(srv.Close)

	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	headers := http.Header{
		"X-User-Id":        []string{testUserID},
		"X-Correlation-Id": []string{"5126799a-0938-4706-93ed-b12dbc7e7726"},
	}
	conn, resp, err := websocket.DefaultDialer.Dial(url, headers)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	defer func() { _ = resp.Body.Close() }()

	// El log sale después del upgrade, así que puede no estar todavía
	// cuando el cliente ya terminó el handshake.
	assert.Eventually(t, func() bool {
		out := logs.String()
		return strings.Contains(out, "websocket connection opened") &&
			strings.Contains(out, "correlationId=5126799a-0938-4706-93ed-b12dbc7e7726")
	}, 2*time.Second, 10*time.Millisecond)
}

func TestWebSocket_MissingCorrelationIDHeader_GeneratesOne(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())

	logs := &syncBuffer{}
	srv := httptest.NewServer(transport.WebSocket(hub, nil, nil,
		slog.New(slog.NewTextHandler(logs, nil)), testMaxMessageLength, ""))
	t.Cleanup(srv.Close)

	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	headers := http.Header{"X-User-Id": []string{testUserID}}
	conn, resp, err := websocket.DefaultDialer.Dial(url, headers)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	defer func() { _ = resp.Body.Close() }()

	uuidLog := regexp.MustCompile(`websocket connection opened.*correlationId=[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)
	assert.Eventually(t, func() bool {
		return uuidLog.MatchString(logs.String())
	}, 2*time.Second, 10*time.Millisecond, "sin el header debe generarse un UUID para no perder el id en el log")
}
