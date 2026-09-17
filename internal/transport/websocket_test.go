package transport_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestWebSocket_MissingUserIDHeader_RejectsWithUnauthorized(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())

	srv := httptest.NewServer(transport.WebSocket(hub, discardLogger()))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL) //nolint:noctx // test contra un httptest.Server local
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
}

func TestWebSocket_WithUserIDHeader_UpgradesSuccessfully(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())

	srv := httptest.NewServer(transport.WebSocket(hub, discardLogger()))
	t.Cleanup(srv.Close)

	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	headers := http.Header{"X-User-Id": []string{"00000000-0000-4000-8000-000000000000"}}

	conn, resp, err := websocket.DefaultDialer.Dial(url, headers)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
}
