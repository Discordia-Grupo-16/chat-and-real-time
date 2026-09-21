package transport_test

import (
	"bytes"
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

	srv := httptest.NewServer(transport.WebSocket(hub, discardLogger(), testMaxMessageLength))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL) //nolint:noctx // test contra un httptest.Server local
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
}

func TestWebSocket_WithUserIDHeader_UpgradesSuccessfully(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())

	srv := httptest.NewServer(transport.WebSocket(hub, discardLogger(), testMaxMessageLength))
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

	srv := httptest.NewServer(transport.WebSocket(hub, discardLogger(), 5))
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

func TestWebSocket_ValidMessage_ReachesLoggingHandler(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())

	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))

	srv := httptest.NewServer(transport.WebSocket(hub, logger, testMaxMessageLength))
	t.Cleanup(srv.Close)

	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	const userID = "00000000-0000-4000-8000-000000000000"
	headers := http.Header{"X-User-Id": []string{userID}}
	conn, resp, err := websocket.DefaultDialer.Dial(url, headers)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	defer func() { _ = resp.Body.Close() }()

	send, err := json.Marshal(realtime.MessageSendFrame{
		Type:            realtime.FrameTypeMessageSend,
		ChannelID:       "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a01",
		Content:         "hola",
		ClientMessageID: "c1c2c3c4-d1d2-4e3e-8f4f-a5a6b7b8c9c0",
	})
	require.NoError(t, err)
	require.NoError(t, conn.WriteMessage(websocket.TextMessage, send))

	// Sin ErrorFrame de vuelta: un mensaje válido no contesta nada por el
	// socket (eso lo agrega SCRUM-135 con el ack). Lo que hay que ver es
	// que el handler lo procesó.
	require.Eventually(t, func() bool {
		return strings.Contains(logs.String(), userID)
	}, 2*time.Second, 10*time.Millisecond, "el mensaje válido debería llegar al handler y quedar logueado")
}

func TestWebSocket_ContentOverConfiguredLimit_RejectedWithMaxLengthInDetails(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())

	srv := httptest.NewServer(transport.WebSocket(hub, discardLogger(), 5))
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
