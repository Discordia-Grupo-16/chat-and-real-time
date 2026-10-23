package bus_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
)

const staffID = "5c1f2a3b-4d5e-4f60-8a7b-9c0d1e2f3a4b"

func suspendedEvent(t *testing.T, data any, opts ...pubsub.EnvelopeOption) pubsub.Envelope {
	t.Helper()
	event, err := pubsub.NewEnvelope(bus.EventUserSuspended, "identity", data, opts...)
	require.NoError(t, err)
	return event
}

// instanceWithConsumer es una instancia de chat con el consumer de la
// suspensión suscripto al bus compartido.
func instanceWithConsumer(t *testing.T, memBus pubsub.Bus) *instance {
	t.Helper()
	inst := newInstance(t, memBus)
	require.NoError(t, bus.SubscribeUserSuspended(context.Background(), memBus, inst.hub, discardLogger))
	return inst
}

func requireSuspendedClose(t *testing.T, client *websocket.Conn) {
	t.Helper()

	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err := client.ReadMessage()
	require.Error(t, err)

	var closeErr *websocket.CloseError
	require.True(t, errors.As(err, &closeErr), "se esperaba un close frame, no otro tipo de error: %v", err)
	assert.Equal(t, 4403, closeErr.Code)
	assert.Equal(t, "account_suspended", closeErr.Text)
}

// requireStillOpen verifica que el socket sigue abierto: la lectura vence por
// timeout y no por un close frame ni por un error de conexión.
func requireStillOpen(t *testing.T, client *websocket.Conn) {
	t.Helper()

	_ = client.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, _, err := client.ReadMessage()
	var netErr net.Error
	require.True(t, errors.As(err, &netErr) && netErr.Timeout(), "el socket tendría que seguir abierto: %v", err)
}

func TestUserSuspended_ClosesTheUserSocketWith4403(t *testing.T) {
	memBus := pubsubtest.New()
	inst := instanceWithConsumer(t, memBus)
	client := inst.connectAs(t, userID)

	require.NoError(t, memBus.Publish(context.Background(),
		suspendedEvent(t, bus.UserSuspended{UserID: userID, SuspendedBy: staffID})))

	requireSuspendedClose(t, client)
	assert.Empty(t, memBus.DeadLettered())
}

// Es el fan-out de la cola por instancia: el usuario tiene un socket en cada
// instancia y cada una tiene que cerrar el suyo. Con una cola compartida solo
// uno de los dos clientes recibiría el 4403.
func TestUserSuspended_EveryInstanceClosesItsOwnSockets(t *testing.T) {
	memBus := pubsubtest.New()
	instanceA := instanceWithConsumer(t, memBus)
	instanceB := instanceWithConsumer(t, memBus)
	clientA := instanceA.connectAs(t, userID)
	clientB := instanceB.connectAs(t, userID)

	require.NoError(t, memBus.Publish(context.Background(),
		suspendedEvent(t, bus.UserSuspended{UserID: userID, SuspendedBy: staffID})))

	requireSuspendedClose(t, clientA)
	requireSuspendedClose(t, clientB)
}

func TestUserSuspended_OnlyThatUserIsDisconnected(t *testing.T) {
	memBus := pubsubtest.New()
	inst := instanceWithConsumer(t, memBus)
	suspended := inst.connectAs(t, userID)
	other := inst.connectAs(t, authorID)

	require.NoError(t, memBus.Publish(context.Background(),
		suspendedEvent(t, bus.UserSuspended{UserID: userID, SuspendedBy: staffID})))

	requireSuspendedClose(t, suspended)
	requireStillOpen(t, other)
}

// El caso de las 10:03 (plan, sección 6.3): el evento de una suspensión vieja
// llega tarde, cuando el usuario ya fue reactivado y abrió un socket nuevo.
func TestUserSuspended_LateEventKeepsNewerConnection(t *testing.T) {
	memBus := pubsubtest.New()
	inst := instanceWithConsumer(t, memBus)
	client := inst.connectAs(t, userID)

	late := suspendedEvent(t, bus.UserSuspended{UserID: userID, SuspendedBy: staffID},
		pubsub.WithOccurredAt(time.Now().Add(-time.Minute)))
	require.NoError(t, memBus.Publish(context.Background(), late))

	requireStillOpen(t, client)
	assert.Empty(t, memBus.DeadLettered())
}

func TestUserSuspended_DuplicateEventIsHarmless(t *testing.T) {
	memBus := pubsubtest.New()
	inst := instanceWithConsumer(t, memBus)
	first := inst.connectAs(t, userID)
	event := suspendedEvent(t, bus.UserSuspended{UserID: userID, SuspendedBy: staffID})

	require.NoError(t, memBus.Publish(context.Background(), event))
	requireSuspendedClose(t, first)

	// El usuario se reactiva y vuelve a conectarse; el duplicado del mismo
	// evento llega después y no le corta la sesión nueva.
	second := inst.connectAs(t, userID)
	require.NoError(t, memBus.Publish(context.Background(), event))

	requireStillOpen(t, second)
	assert.Empty(t, memBus.DeadLettered())
}

func TestUserSuspended_NoConnectionsIsNotAnError(t *testing.T) {
	memBus := pubsubtest.New()
	instanceWithConsumer(t, memBus)

	err := memBus.Publish(context.Background(),
		suspendedEvent(t, bus.UserSuspended{UserID: userID, SuspendedBy: staffID}))

	require.NoError(t, err)
	assert.Empty(t, memBus.DeadLettered(), "no tener sockets del usuario es lo normal en N-1 instancias")
}

// closerRecorder es un bus.UserCloser que anota si le pidieron cerrar algo.
type closerRecorder struct {
	mu    sync.Mutex
	calls int
}

func (c *closerRecorder) CloseUser(string, time.Time, int, string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	return 0
}

func TestUserSuspended_InvalidPayload_IsDroppedWithoutRetries(t *testing.T) {
	cases := map[string]bus.UserSuspended{
		"userId vacío":         {UserID: "", SuspendedBy: staffID},
		"userId no es un uuid": {UserID: "no-es-uuid", SuspendedBy: staffID},
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			memBus := pubsubtest.New()
			memBus.MaxRetries = 3
			closer := &closerRecorder{}
			require.NoError(t, bus.SubscribeUserSuspended(context.Background(), memBus, closer, discardLogger))

			require.NoError(t, memBus.Publish(context.Background(), suspendedEvent(t, data)))

			assert.Zero(t, closer.calls, "un payload inválido no cierra nada")
			assert.Len(t, memBus.DeadLettered(), 1)
		})
	}
}
