package realtime_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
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

// registeredHandler es un ConnectHandler que suscribe la conexión a
// "server-1" y avisa por ready. Serve lo llama después de Register, así que
// recibir de ready garantiza que el hub ya conoce a la conexión (y a su
// userID), sin tener que sondear.
type registeredHandler struct {
	ready chan struct{}
}

func (h registeredHandler) HandleConnect(_ context.Context, subs realtime.Subscriber, _ string) error {
	subs.Subscribe("server-1")
	h.ready <- struct{}{}
	return nil
}

func newRegisteredHandler() registeredHandler {
	return registeredHandler{ready: make(chan struct{}, 8)}
}

func awaitRegistered(t *testing.T, h registeredHandler, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-h.ready:
		case <-time.After(2 * time.Second):
			t.Fatal("la conexión no se registró a tiempo")
		}
	}
}

func requireCloseError(t *testing.T, client *websocket.Conn, code int, text string) {
	t.Helper()
	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	_, _, err := client.ReadMessage()
	require.Error(t, err)

	closeErr, ok := err.(*websocket.CloseError)
	require.True(t, ok, "se esperaba un close frame, no otro tipo de error: %v", err)
	assert.Equal(t, code, closeErr.Code)
	assert.Equal(t, text, closeErr.Text)
}

func TestHub_CloseUser_ClosesWithGivenCode(t *testing.T) {
	const userID = "0b9a3f57-2a71-4c1e-8f2a-7c1d4b2e9c10"
	ready := newRegisteredHandler()
	hub, url, conns := testHub(t, realtime.WithUserID(userID), realtime.WithConnectHandler(ready))

	client := dial(t, url)
	<-conns
	awaitRegistered(t, ready, 1)

	closed := hub.CloseUser(userID, time.Now(), realtime.CloseAccountSuspended, realtime.CloseReasonAccountSuspended)

	assert.Equal(t, 1, closed)
	requireCloseError(t, client, 4403, "account_suspended")
	assert.False(t, hub.HasUser(userID), "la conexión cerrada tiene que salir del índice por usuario")
}

func TestHub_CloseUser_ClosesEveryConnectionOfTheUser(t *testing.T) {
	const userID = "0b9a3f57-2a71-4c1e-8f2a-7c1d4b2e9c10"
	ready := newRegisteredHandler()
	hub, url, conns := testHub(t, realtime.WithUserID(userID), realtime.WithConnectHandler(ready))

	tabA := dial(t, url)
	<-conns
	tabB := dial(t, url)
	<-conns
	awaitRegistered(t, ready, 2)

	closed := hub.CloseUser(userID, time.Now(), realtime.CloseAccountSuspended, realtime.CloseReasonAccountSuspended)

	assert.Equal(t, 2, closed)
	requireCloseError(t, tabA, 4403, "account_suspended")
	requireCloseError(t, tabB, 4403, "account_suspended")
}

func TestHub_CloseUser_KeepsConnectionsOpenedAfterTheCutoff(t *testing.T) {
	const userID = "0b9a3f57-2a71-4c1e-8f2a-7c1d4b2e9c10"
	ready := newRegisteredHandler()
	hub, url, conns := testHub(t, realtime.WithUserID(userID), realtime.WithConnectHandler(ready))

	client := dial(t, url)
	<-conns
	awaitRegistered(t, ready, 1)

	// Un corte una hora atrás deja a la conexión como posterior al evento sin
	// depender de la resolución del reloj (E13).
	closed := hub.CloseUser(userID, time.Now().Add(-time.Hour), realtime.CloseAccountSuspended, realtime.CloseReasonAccountSuspended)

	assert.Equal(t, 0, closed)
	hub.Broadcast("server-1", []byte(`{"type":"message.created"}`))
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := client.ReadMessage()
	require.NoError(t, err, "la conexión posterior al corte tiene que seguir abierta")
	assert.Equal(t, `{"type":"message.created"}`, string(payload))
}

func TestHub_CloseUser_UnknownUser_ReturnsZero(t *testing.T) {
	hub := realtime.NewHub()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go hub.Run(ctx)

	closed := hub.CloseUser("nadie", time.Now(), realtime.CloseAccountSuspended, realtime.CloseReasonAccountSuspended)

	assert.Equal(t, 0, closed)
}

func TestHub_CloseUser_DoesNotTouchOtherUsers(t *testing.T) {
	const suspended, other = "user-suspended", "user-other"
	ids := []string{suspended, other}
	var next atomic.Int32
	// testHub aplica las mismas opciones a cada conexión: esta reparte un
	// userID distinto por conexión, en el orden en que se hacen los dial.
	perConnUser := func(c *realtime.Conn) {
		realtime.WithUserID(ids[next.Add(1)-1])(c)
	}
	ready := newRegisteredHandler()
	hub, url, conns := testHub(t, perConnUser, realtime.WithConnectHandler(ready))

	suspendedClient := dial(t, url)
	<-conns
	otherClient := dial(t, url)
	<-conns
	awaitRegistered(t, ready, 2)

	closed := hub.CloseUser(suspended, time.Now(), realtime.CloseAccountSuspended, realtime.CloseReasonAccountSuspended)

	assert.Equal(t, 1, closed)
	requireCloseError(t, suspendedClient, 4403, "account_suspended")
	assert.True(t, hub.HasUser(other))
	hub.Broadcast("server-1", []byte("hola"))
	_ = otherClient.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := otherClient.ReadMessage()
	require.NoError(t, err, "la conexión de otro usuario no se tiene que cerrar")
	assert.Equal(t, "hola", string(payload))
}
