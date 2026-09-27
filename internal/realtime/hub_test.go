package realtime_test

import (
	"context"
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
)

// testHub levanta un Hub corriendo y un servidor HTTP que hace el upgrade
// de cada conexión entrante, la registra y publica el *realtime.Conn del
// lado servidor en connsCh — así el test puede llamar Subscribe/Broadcast
// sobre la instancia real, no solo mirar el socket desde el lado cliente.
// opts se le pasa tal cual a cada realtime.NewConn, para los tests que
// necesitan un MaxMessageLength o un MessageSendHandler particular.
func testHub(t *testing.T, opts ...realtime.ConnOption) (hub *realtime.Hub, url string, connsCh <-chan *realtime.Conn) {
	t.Helper()

	hub = realtime.NewHub()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go hub.Run(ctx)

	// srv.Close no cierra los WebSocket hijackeados: se espera a que cada
	// Serve termine (los clientes ya se cerraron, sus cleanups corren antes)
	// para que ninguna goroutine lea los timers del heartbeat después del
	// test, cuando internal_test.go los pisa (data race bajo -race).
	var serving sync.WaitGroup
	t.Cleanup(serving.Wait)

	conns := make(chan *realtime.Conn, 8)
	upgrader := websocket.Upgrader{}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgrader.Upgrade(w, r, nil)
		require.NoError(t, err)
		conn := realtime.NewConn(hub, ws, opts...)
		conns <- conn
		serving.Add(1)
		go func() {
			defer serving.Done()
			conn.Serve()
		}()
	}))
	t.Cleanup(srv.Close)

	return hub, "ws" + strings.TrimPrefix(srv.URL, "http"), conns
}

func dial(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	c, resp, err := websocket.DefaultDialer.Dial(url, nil)
	if resp != nil {
		defer func() { _ = resp.Body.Close() }()
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestHub_BroadcastDeliversOnlyToSubscribers(t *testing.T) {
	hub, url, conns := testHub(t)

	memberClient := dial(t, url)
	memberConn := <-conns
	hub.Subscribe("server-1", memberConn)

	strangerClient := dial(t, url)
	<-conns // registrado pero no suscripto a server-1

	hub.Broadcast("server-1", []byte(`{"type":"message.created"}`))

	_ = memberClient.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := memberClient.ReadMessage()
	require.NoError(t, err)
	assert.Equal(t, `{"type":"message.created"}`, string(payload))

	_ = strangerClient.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, _, err = strangerClient.ReadMessage()
	assert.Error(t, err, "un cliente no suscripto no debería recibir el broadcast")
}

func TestHub_BroadcastToServerWithNoSubscribers_DoesNotPanic(t *testing.T) {
	hub, _, _ := testHub(t)

	assert.NotPanics(t, func() {
		hub.Broadcast("servidor-vacio", []byte("hola"))
	})
}

func TestHub_ClientClose_UnregistersWithoutBlockingFutureBroadcasts(t *testing.T) {
	hub, url, conns := testHub(t)

	client := dial(t, url)
	conn := <-conns
	hub.Subscribe("server-1", conn)

	require.NoError(t, client.Close())

	assert.Eventually(t, func() bool {
		hub.Broadcast("server-1", []byte("x"))
		return true
	}, time.Second, 10*time.Millisecond)
}

func TestHub_Shutdown_ClosesConnectionsWithGoingAway(t *testing.T) {
	const userID = "0b9a3f57-2a71-4c1e-8f2a-7c1d4b2e9c10"
	hub, url, conns := testHub(t, realtime.WithUserID(userID))

	client := dial(t, url)
	<-conns
	// Shutdown espera con un WaitGroup al que Register le suma; si corre antes
	// de que Serve registre la conexión, no la ve y la conexión no se cierra.
	require.Eventually(t, func() bool { return hub.HasUser(userID) }, 2*time.Second, 5*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	hub.Shutdown(ctx)

	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	_, _, err := client.ReadMessage()
	require.Error(t, err)

	closeErr, ok := err.(*websocket.CloseError)
	require.True(t, ok, "se esperaba un close frame, no otro tipo de error: %v", err)
	assert.Equal(t, websocket.CloseGoingAway, closeErr.Code)
}

func TestHub_Shutdown_WithNoConnections_ReturnsImmediately(t *testing.T) {
	hub := realtime.NewHub()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go hub.Run(ctx)

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutdownCancel()

	done := make(chan struct{})
	go func() {
		hub.Shutdown(shutdownCtx)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Shutdown no volvió sin conexiones registradas")
	}
}
