package realtime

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

	// srv.Close no cierra los WebSocket ya hijackeados: sin esperar a que
	// Serve termine, la goroutine de la conexión sigue leyendo pongWait
	// mientras el cleanup de withShortHeartbeat lo restaura (data race).
	// Este cleanup corre después de los de dialClient (LIFO), o sea con el
	// cliente ya cerrado, y antes del que restaura los timers.
	var serving sync.WaitGroup
	t.Cleanup(serving.Wait)

	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgrader.Upgrade(w, r, nil)
		require.NoError(t, err)
		serving.Add(1)
		go func() {
			defer serving.Done()
			NewConn(hub, ws).Serve()
		}()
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
	hub.Subscribe("server-1", conn)

	for i := 0; i < sendBuffer; i++ {
		hub.Broadcast("server-1", []byte("msg"))
	}
	// Este broadcast encuentra el buffer lleno: el hub debería descartar
	// la conexión (cerrar send) en vez de bloquearse.
	hub.Broadcast("server-1", []byte("uno de más"))
	// Los canales del hub no tienen buffer: Broadcast vuelve cuando Run lo
	// recibió, no cuando terminó de procesarlo. Esta consulta solo se atiende
	// después, así que al volver el hub ya decidió qué hacer con la conexión
	// y el drenaje de abajo no le libera lugar al broadcast que sigue en vuelo.
	hub.HasUser("")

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

// runHub arranca un hub para tests de caja blanca sobre conexiones
// "crudas" (sin socket): se registran a mano y se mira su send.
func runHub(t *testing.T) *Hub {
	t.Helper()
	hub := NewHub()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go hub.Run(ctx)
	return hub
}

func rawConn(t *testing.T, hub *Hub, userID string) *Conn {
	t.Helper()
	c := NewConn(hub, nil, WithUserID(userID))
	hub.Register(c)
	return c
}

// received devuelve lo próximo que llegue a c.send, o nil si no llega nada
// en un rato.
func received(c *Conn) []byte {
	select {
	case payload := <-c.send:
		return payload
	case <-time.After(100 * time.Millisecond):
		return nil
	}
}

func TestHub_SubscribeUser_SubscribesEveryConnectionOfThatUserOnly(t *testing.T) {
	hub := runHub(t)
	tab1 := rawConn(t, hub, "user-1")
	tab2 := rawConn(t, hub, "user-1")
	other := rawConn(t, hub, "user-2")

	hub.SubscribeUser("user-1", "server-1")
	hub.Broadcast("server-1", []byte("hola"))

	assert.Equal(t, "hola", string(received(tab1)))
	assert.Equal(t, "hola", string(received(tab2)), "un usuario con dos pestañas recibe en las dos")
	assert.Nil(t, received(other))
}

func TestHub_UnsubscribeUser_StopsDelivery(t *testing.T) {
	hub := runHub(t)
	conn := rawConn(t, hub, "user-1")
	hub.SubscribeUser("user-1", "server-1")
	hub.SubscribeUser("user-1", "server-2")

	hub.UnsubscribeUser("user-1", "server-1")
	hub.Broadcast("server-1", []byte("de server-1"))
	hub.Broadcast("server-2", []byte("de server-2"))

	assert.Equal(t, "de server-2", string(received(conn)), "solo se desuscribe del servidor que se abandonó")
	assert.Nil(t, received(conn))
}

func TestHub_SubscribeUser_WithoutConnections_IsANoOp(t *testing.T) {
	hub := runHub(t)

	assert.NotPanics(t, func() {
		hub.SubscribeUser("nadie", "server-1")
		hub.UnsubscribeUser("nadie", "server-1")
	})
	assert.False(t, hub.HasUser("nadie"))
}

func TestHub_HasUser_TracksRegisterAndUnregister(t *testing.T) {
	hub := runHub(t)
	conn := rawConn(t, hub, "user-1")
	assert.True(t, hub.HasUser("user-1"))

	hub.Unregister(conn)

	assert.False(t, hub.HasUser("user-1"), "al cerrarse la conexión sale del índice por usuario")
}

// El guard contra el bug que tiraba el proceso: suscribir una conexión que
// el hub ya cerró la metía en el conjunto con su send cerrado, y el
// siguiente broadcast hacía un send sobre un channel cerrado (panic en la
// goroutine de Run).
func TestHub_SubscribeAfterTheHubClosedTheConnection_IsIgnored(t *testing.T) {
	hub := runHub(t)
	conn := rawConn(t, hub, "user-1")
	hub.Unregister(conn)

	hub.Subscribe("server-1", conn)
	hub.Broadcast("server-1", []byte("hola"))

	// Si Run hubiera entrado en panic, el proceso de test ya no existiría;
	// esto además confirma que sigue atendiendo.
	assert.False(t, hub.HasUser("user-1"))
}

func TestHub_SendToUser_DeliversToEveryConnectionOfThatUserOnly(t *testing.T) {
	hub := runHub(t)
	tab1 := rawConn(t, hub, "user-1")
	tab2 := rawConn(t, hub, "user-1")
	other := rawConn(t, hub, "user-2")

	hub.SendToUser("user-1", []byte("aviso"))

	assert.Equal(t, "aviso", string(received(tab1)))
	assert.Equal(t, "aviso", string(received(tab2)), "un usuario con dos pestañas recibe en las dos")
	assert.Nil(t, received(other))
}

// Es lo que distingue SendToUser de Broadcast: a quien acaban de expulsar el
// relevo lo desuscribe del servidor, pero igual tiene que enterarse.
func TestHub_SendToUser_DoesNotDependOnServerSubscriptions(t *testing.T) {
	hub := runHub(t)
	conn := rawConn(t, hub, "user-1") // registrada y sin suscribir a ningún servidor

	hub.SendToUser("user-1", []byte("aviso"))

	assert.Equal(t, "aviso", string(received(conn)))
}

func TestHub_SendToUser_WithoutConnections_IsANoOp(t *testing.T) {
	hub := runHub(t)

	assert.NotPanics(t, func() { hub.SendToUser("nadie", []byte("aviso")) })
	// Si el hub se hubiera trabado, esta consulta no volvería.
	assert.False(t, hub.HasUser("nadie"))
}

func TestHub_SendToUser_AfterTheConnectionClosed_DeliversNothing(t *testing.T) {
	hub := runHub(t)
	conn := rawConn(t, hub, "user-1")
	hub.Unregister(conn)

	assert.NotPanics(t, func() { hub.SendToUser("user-1", []byte("aviso")) })
	assert.False(t, hub.HasUser("user-1"))
}

func TestHub_SendToUser_DropsConnectionOnceSendBufferIsFull(t *testing.T) {
	origBuffer := sendBuffer
	sendBuffer = 2
	t.Cleanup(func() { sendBuffer = origBuffer })

	hub := runHub(t)
	// Conexión "cruda" a la que nadie le drena send: llena el buffer de
	// forma determinística (ver TestHub_Broadcast_DropsConnectionOnceSendBufferIsFull).
	conn := rawConn(t, hub, "user-1")

	for i := 0; i < sendBuffer; i++ {
		hub.SendToUser("user-1", []byte("msg"))
	}
	hub.SendToUser("user-1", []byte("uno de más"))
	// Esta consulta solo se atiende después de que Run decidió qué hacer con
	// la conexión, y a diferencia de received no le libera lugar al buffer.
	assert.False(t, hub.HasUser("user-1"), "el cliente lento tiene que salir del índice por usuario")

	sendClosed := func() bool {
		for {
			select {
			case _, ok := <-conn.send:
				if !ok {
					return true
				}
			default:
				return false
			}
		}
	}
	assert.Eventually(t, sendClosed, time.Second, 10*time.Millisecond)
}

// Los avisos y los mensajes van por suscripciones separadas: un miembro sin
// VIEW_CHANNEL recibe los avisos de su servidor, pero nunca sus mensajes
// (ADR-0019).
func TestHub_BroadcastNotice_ReachesOnlyNoticeSubscribers(t *testing.T) {
	hub := runHub(t)
	notices := rawConn(t, hub, "user-1")
	messages := rawConn(t, hub, "user-2")
	hub.SubscribeNotices("server-1", notices)
	hub.Subscribe("server-1", messages)

	hub.BroadcastNotice("server-1", []byte("aviso"))

	assert.Equal(t, "aviso", string(received(notices)))
	assert.Nil(t, received(messages), "un aviso no sale por la suscripción de mensajes")
}

func TestHub_Broadcast_DoesNotReachNoticeOnlySubscribers(t *testing.T) {
	hub := runHub(t)
	notices := rawConn(t, hub, "user-1")
	messages := rawConn(t, hub, "user-2")
	hub.SubscribeNotices("server-1", notices)
	hub.Subscribe("server-1", messages)

	hub.Broadcast("server-1", []byte("mensaje"))

	assert.Equal(t, "mensaje", string(received(messages)))
	assert.Nil(t, received(notices), "quien no ve los canales no recibe sus mensajes")
}

func TestHub_SubscribeUserNotices_ReachesEveryConnectionOfThatUserOnly(t *testing.T) {
	hub := runHub(t)
	tab1 := rawConn(t, hub, "user-1")
	tab2 := rawConn(t, hub, "user-1")
	other := rawConn(t, hub, "user-2")

	hub.SubscribeUserNotices("user-1", "server-1")
	hub.BroadcastNotice("server-1", []byte("aviso"))

	assert.Equal(t, "aviso", string(received(tab1)))
	assert.Equal(t, "aviso", string(received(tab2)), "un usuario con dos pestañas recibe en las dos")
	assert.Nil(t, received(other))
}

func TestHub_UnsubscribeUserNotices_StopsOnlyThoseNotices(t *testing.T) {
	hub := runHub(t)
	conn := rawConn(t, hub, "user-1")
	hub.SubscribeUserNotices("user-1", "server-1")
	hub.SubscribeUserNotices("user-1", "server-2")
	hub.SubscribeUser("user-1", "server-1")

	hub.UnsubscribeUserNotices("user-1", "server-1")
	hub.BroadcastNotice("server-1", []byte("aviso de server-1"))
	hub.BroadcastNotice("server-2", []byte("aviso de server-2"))
	hub.Broadcast("server-1", []byte("mensaje de server-1"))

	assert.Equal(t, "aviso de server-2", string(received(conn)))
	assert.Equal(t, "mensaje de server-1", string(received(conn)), "los mensajes no dependen de los avisos")
	assert.Nil(t, received(conn))
}

func TestHub_BroadcastNotice_AfterTheConnectionClosed_DoesNotPanic(t *testing.T) {
	hub := runHub(t)
	conn := rawConn(t, hub, "user-1")
	hub.SubscribeNotices("server-1", conn)
	hub.Unregister(conn)

	hub.SubscribeNotices("server-1", conn)
	assert.NotPanics(t, func() { hub.BroadcastNotice("server-1", []byte("aviso")) })
	// Si Run se hubiera trabado o caído, esta consulta no volvería.
	assert.False(t, hub.HasUser("user-1"))
}
