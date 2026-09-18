package realtime

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Tests de caja blanca: viven en el package realtime (no realtime_test)
// porque necesitan pisar los timers del heartbeat y mirar el canal send
// sin pasar por un socket real, para no depender de temporizaciones de
// red. El comportamiento observable desde afuera (broadcast, shutdown,
// unregister) ya está cubierto en hub_test.go.

func withShortHeartbeat(t *testing.T, ping, pong time.Duration) {
	t.Helper()
	origPing, origPong := pingPeriod, pongWait
	pingPeriod, pongWait = ping, pong
	t.Cleanup(func() { pingPeriod, pongWait = origPing, origPong })
}

func startEchoHub(t *testing.T) (hub *Hub, url string) {
	t.Helper()

	hub = NewHub()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go hub.Run(ctx)

	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgrader.Upgrade(w, r, nil)
		require.NoError(t, err)
		go NewConn(hub, ws).Serve()
	}))
	t.Cleanup(srv.Close)

	return hub, "ws" + strings.TrimPrefix(srv.URL, "http")
}

func dialClient(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	c, resp, err := websocket.DefaultDialer.Dial(url, nil)
	if resp != nil {
		defer func() { _ = resp.Body.Close() }()
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestConn_ClientRespondingToPings_StaysOpen(t *testing.T) {
	withShortHeartbeat(t, 15*time.Millisecond, 200*time.Millisecond)
	_, url := startEchoHub(t)

	client := dialClient(t, url)

	readErr := make(chan error, 1)
	go func() {
		for {
			if _, _, err := client.ReadMessage(); err != nil {
				readErr <- err
				return
			}
		}
	}()

	// El cliente de gorilla contesta pong automáticamente ante cada ping
	// mientras esté leyendo — suficiente para sostener varios ciclos de
	// heartbeat sin que el servidor la dé por muerta.
	select {
	case err := <-readErr:
		t.Fatalf("la conexión se cerró sola pese a contestar los pings: %v", err)
	case <-time.After(120 * time.Millisecond):
	}
}

func TestConn_ClientNotRespondingToPings_ServerClosesAfterPongWait(t *testing.T) {
	withShortHeartbeat(t, 15*time.Millisecond, 60*time.Millisecond)
	_, url := startEchoHub(t)

	client := dialClient(t, url)

	client.SetPingHandler(func(string) error { return nil }) // traga el ping, no contesta pong

	readErr := make(chan error, 1)
	go func() {
		for {
			if _, _, err := client.ReadMessage(); err != nil {
				readErr <- err
				return
			}
		}
	}()

	select {
	case <-readErr:
	case <-time.After(2 * time.Second):
		t.Fatal("el servidor no cerró la conexión al no recibir pong antes de pongWait")
	}
}

func TestHub_Broadcast_DropsConnectionOnceSendBufferIsFull(t *testing.T) {
	origBuffer := sendBuffer
	sendBuffer = 2
	t.Cleanup(func() { sendBuffer = origBuffer })

	hub := NewHub()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go hub.Run(ctx)

	// Conexión "cruda": se registra y se suscribe, pero nunca arranca
	// Serve/writePump, así que nadie drena send — permite llenar el buffer
	// de forma determinística sin depender de que el otro lado no lea.
	conn := NewConn(hub, nil)
	hub.Register(conn)
	hub.Subscribe("channel-1", conn)

	for i := 0; i < sendBuffer; i++ {
		hub.Broadcast("channel-1", []byte("msg"))
	}
	// Este broadcast encuentra el buffer lleno: el hub debería descartar
	// la conexión (cerrar send) en vez de bloquearse.
	hub.Broadcast("channel-1", []byte("uno de más"))

	sendClosed := func() bool {
		for {
			select {
			case _, ok := <-conn.send:
				if !ok {
					return true // canal cerrado ⇒ el hub descartó la conexión
				}
				// valor que ya estaba en el buffer, seguir drenando
			default:
				return false
			}
		}
	}
	assert.Eventually(t, sendClosed, time.Second, 10*time.Millisecond)
}
