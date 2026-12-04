package bus_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// Estos tests corren contra un RabbitMQ real y se saltan solos si no hay
// ninguno alcanzable, para que `go test ./...` siga andando sin broker:
//
//	docker compose up -d rabbitmq
//	go test ./internal/bus/ -run Integration -v
//
// SCRUM-138 los reemplaza por el test de dos instancias reales del servicio
// con testcontainers; este es el chequeo temprano de que el fan-out por cola
// por instancia anda de verdad sobre el broker.

func integrationClient(t *testing.T, cfg pubsub.Config) *pubsub.Client {
	t.Helper()

	client, err := pubsub.Connect(context.Background(), cfg, pubsub.WithLogger(discardLogger))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestIntegration_ClientReady_ReportsBrokerConnection(t *testing.T) {
	client, err := pubsub.Connect(context.Background(), integrationConfig(t), pubsub.WithLogger(discardLogger))
	require.NoError(t, err)

	assert.NoError(t, client.Ready(context.Background()), "con el broker arriba el /readyz da 200")

	require.NoError(t, client.Close())
	assert.ErrorIs(t, client.Ready(context.Background()), pubsub.ErrClosed, "sin conexión el /readyz da 503")
}

func integrationConfig(t *testing.T) pubsub.Config {
	t.Helper()

	url := os.Getenv("RABBITMQ_URL")
	if url == "" {
		url = "amqp://localhost:5672/"
	}

	conn, err := amqp.Dial(url)
	if err != nil {
		t.Skipf("no hay un RabbitMQ alcanzable en %q, se saltan los tests de integración: %v", url, err)
	}
	_ = conn.Close()

	// Un exchange propio por test: no se pisan entre sí ni ensucian el
	// broker de quien lo corra en local.
	suffix := uuid.NewString()[:8]
	cfg := pubsub.Config{
		URL:                   url,
		Exchange:              "discordia.events.chat-itest-" + suffix,
		DeadLetterExchange:    "discordia.events.chat-itest-" + suffix + ".dlx",
		ServiceName:           "chat-itest",
		Prefetch:              8,
		MaxRetries:            1,
		RetryInitialDelay:     10 * time.Millisecond,
		RetryMaxDelay:         50 * time.Millisecond,
		PublishTimeout:        5 * time.Second,
		ReconnectInitialDelay: 50 * time.Millisecond,
		ReconnectMaxDelay:     500 * time.Millisecond,
	}
	t.Cleanup(func() { deleteTestTopology(url, cfg) })
	return cfg
}

// sharedTestQueue es la cola compartida (durable) que crea el test de
// topología equivocada; las colas por instancia se van solas.
const sharedTestQueue = "chat.itest-wrong-topology"

// deleteTestTopology borra lo durable que dejan los tests, para no ensuciar
// el broker de desarrollo.
func deleteTestTopology(url string, cfg pubsub.Config) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()
	ch, err := conn.Channel()
	if err != nil {
		return
	}
	projectionQueue := bus.CommunityProjectionQueue(cfg.ServiceName)
	for _, queue := range []string{sharedTestQueue, projectionQueue} {
		_, _ = ch.QueueDelete(queue, false, false, false)
		_, _ = ch.QueueDelete(queue+".dlq", false, false, false)
	}
	_ = ch.ExchangeDelete(cfg.Exchange, false, false)
	_ = ch.ExchangeDelete(cfg.DeadLetterExchange, false, false)
}

// TestIntegration_FanOutAcrossTwoInstances verifica sobre un broker real lo
// que hace o rompe el sprint: dos instancias (dos conexiones al broker, cada
// una con su hub y su cola por instancia) reciben el mismo mensaje, y los
// clientes WebSocket conectados a cada una lo ven.
func TestIntegration_FanOutAcrossTwoInstances(t *testing.T) {
	cfg := integrationConfig(t)

	clientA := integrationClient(t, cfg)
	clientB := integrationClient(t, cfg)

	instanceA := newInstance(t, clientA)
	instanceB := newInstance(t, clientB)

	wsOnA := instanceA.connectSubscribed(t, serverID)
	wsOnB := instanceB.connectSubscribed(t, serverID)

	// Subscribe vuelve cuando el consumer ya está declarado y ligado, así
	// que lo que se publique desde acá se entrega.
	require.NoError(t, bus.NewPublisher(clientA).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))

	assert.Equal(t, "hola", readFrame(t, wsOnA)["content"])
	assert.Equal(t, "hola", readFrame(t, wsOnB)["content"], "el cliente de la otra instancia también lo tiene que recibir")
}

// TestIntegration_SharedQueueWouldStarveOneInstance documenta el bug que la
// cola por instancia evita: si dos instancias consumen chat.message.sent de
// una cola COMPARTIDA, cada mensaje le llega a una sola. Es el mismo bus y el
// mismo publisher, cambiando solo la semántica de cola.
func TestIntegration_SharedQueueWouldStarveOneInstance(t *testing.T) {
	cfg := integrationConfig(t)

	clientA := integrationClient(t, cfg)
	clientB := integrationClient(t, cfg)

	received := make(chan string, 4)
	handler := func(name string) pubsub.Handler {
		return func(context.Context, pubsub.Envelope) error {
			received <- name
			return nil
		}
	}
	spec := pubsub.Subscription{
		Queue:       pubsub.SharedQueue(sharedTestQueue),
		BindingKeys: []string{bus.EventMessageSent},
	}
	require.NoError(t, clientA.Subscribe(context.Background(), spec, handler("A")))
	require.NoError(t, clientB.Subscribe(context.Background(), spec, handler("B")))

	require.NoError(t, bus.NewPublisher(clientA).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))

	select {
	case <-received:
	case <-time.After(2 * time.Second):
		t.Fatal("ninguna instancia recibió el mensaje")
	}
	select {
	case second := <-received:
		t.Fatalf("con cola compartida el mensaje llegó también a la instancia %s; se esperaba una sola", second)
	case <-time.After(300 * time.Millisecond):
	}
}

// TestIntegration_StartWiresProjectionRelayAndFanOut recorre sobre un
// broker real tres de los cuatro consumers que arma Start: un usuario conectado sin
// suscripciones; community publica member.joined; la proyección lo aplica
// (cola compartida) y releva chat.membership.changed; la instancia lo
// recibe (cola por instancia) y suscribe la conexión al servidor; un
// chat.message.sent de ese servidor le llega al cliente.
func TestIntegration_StartWiresProjectionRelayAndFanOut(t *testing.T) {
	cfg := integrationConfig(t)
	t.Setenv("SERVICE_NAME", "chat-itest")
	t.Setenv("RABBITMQ_URL", cfg.URL)
	t.Setenv("RABBITMQ_EXCHANGE", cfg.Exchange)
	t.Setenv("RABBITMQ_DEAD_LETTER_EXCHANGE", cfg.DeadLetterExchange)

	// El bus en memoria de newInstance queda sin uso: el consumer de este
	// test es el que arma bus.Start contra el broker real.
	instance := newInstance(t, pubsubtest.New())
	hub := newSignalingHub(instance.hub)
	proj := &projectionRecorder{}
	client, err := bus.Start(context.Background(), hub, proj, nil, nil, nil, discardLogger, &bannedWordProjectionRecorder{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	ws := instance.connectAs(t, userID)

	joined, err := pubsub.NewEnvelope(bus.EventMemberJoined, "community", bus.MemberChanged{ServerID: serverID, UserID: userID})
	require.NoError(t, err)
	require.NoError(t, client.Publish(context.Background(), joined))

	// Los permisos van con la membresía: community publica los dos al aceptar
	// una invitación, y estar suscrito pide membresía activa y VIEW_CHANNEL
	// (ADR-0011). Con el joined solo, el relevo desuscribe en vez de suscribir.
	// El orden de llegada no importa: los dos disparan el relevo y el que
	// llegue segundo encuentra la proyección completa.
	granted, err := pubsub.NewEnvelope(bus.EventPermissionsChanged, "community", bus.PermissionsChanged{
		ServerID: serverID,
		Members: []bus.MemberPermissions{
			{UserID: userID, Permissions: domain.PermissionViewChannel | domain.PermissionSendMessages},
		},
	})
	require.NoError(t, err)
	require.NoError(t, client.Publish(context.Background(), granted))

	select {
	case <-hub.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("el relevo no llegó a suscribir al usuario conectado")
	}

	require.NoError(t, bus.NewPublisher(client).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))
	// Antes del mensaje llegan los avisos de UI de la membresía (ADR-0017), con
	// un orden que depende de los consumers: lo que importa acá es el fan-out.
	for {
		frame := readFrame(t, ws)
		if frame["type"] == realtime.FrameTypeMessageCreated {
			assert.Equal(t, "hola", frame["content"])
			return
		}
	}
}
