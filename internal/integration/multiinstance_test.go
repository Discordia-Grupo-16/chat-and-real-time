// Package integration prueba SCRUM-138 de punta a punta: dos instancias
// reales de discordia-chat (cada una con su propio hub, su propia conexión
// al bus y su propio servidor HTTP/WebSocket) contra un MongoDB y un
// RabbitMQ reales, levantados con testcontainers.
//
// internal/bus/integration_test.go ya prueba el fan-out contra un broker
// real, pero publicando el evento directo con bus.NewPublisher: no pasa por
// el protocolo. Este test entra por donde entra un cliente de verdad —un
// MessageSendFrame por WebSocket— y sale por donde sale: autorización
// contra la proyección (SCRUM-137), persistencia en Mongo (SCRUM-135), ack
// al emisor y chat.message.sent de vuelta a las dos instancias.
//
// Se salta solo si no hay un Docker alcanzable (SkipIfProviderIsNotHealthy),
// igual que los tests de internal/bus/ se saltan sin un RabbitMQ real.
package integration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcmongodb "github.com/testcontainers/testcontainers-go/modules/mongodb"
	tcrabbitmq "github.com/testcontainers/testcontainers-go/modules/rabbitmq"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/config"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/presence"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// TestIntegration_TwoRealInstancesEndToEnd es el criterio de éxito del
// sprint (PLAN-SPRINT-1 §9), automatizado: crear canal → enviar un mensaje
// por WebSocket a una instancia → verlo aparecer en tiempo real en un
// segundo cliente conectado a OTRA instancia, con Mongo y RabbitMQ reales
// de por medio.
func TestIntegration_TwoRealInstancesEndToEnd(t *testing.T) {
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctx := context.Background()
	suffix := uuid.NewString()[:8]

	mongoContainer, err := tcmongodb.Run(ctx, "mongo:7")
	require.NoError(t, err)
	t.Cleanup(func() { _ = mongoContainer.Terminate(ctx) })

	rabbitContainer, err := tcrabbitmq.Run(ctx, "rabbitmq:4-management")
	require.NoError(t, err)
	t.Cleanup(func() { _ = rabbitContainer.Terminate(ctx) })

	mongoURI, err := mongoContainer.ConnectionString(ctx)
	require.NoError(t, err)
	amqpURL, err := rabbitContainer.AmqpURL(ctx)
	require.NoError(t, err)

	// bus.Start lee la config del broker del entorno del proceso
	// (pubsub.LoadConfig). Un exchange propio por corrida para no pisar a
	// quien corra esto en paralelo.
	t.Setenv("SERVICE_NAME", "chat")
	t.Setenv("RABBITMQ_URL", amqpURL)
	t.Setenv("RABBITMQ_EXCHANGE", "discordia.events.chat-itest-"+suffix)
	t.Setenv("RABBITMQ_DEAD_LETTER_EXCHANGE", "discordia.events.chat-itest-"+suffix+".dlx")

	cfg := config.Config{
		MongoURI:                    mongoURI,
		MongoDB:                     "discordia_chat_itest_" + suffix,
		MongoMaxPoolSize:            20,
		MongoConnectTimeout:         10 * time.Second,
		MongoServerSelectionTimeout: 10 * time.Second,
		MongoOperationTimeout:       10 * time.Second,
		MaxMessageLength:            2000,
	}

	// Dos instancias reales del servicio, cada una con su propia conexión a
	// Mongo y su propia conexión al broker, como dos réplicas en producción.
	instanceA := newServiceInstance(ctx, t, cfg)
	instanceB := newServiceInstance(ctx, t, cfg)

	serverID := uuid.NewString()
	channelID := uuid.NewString()
	userA := uuid.NewString()
	userB := uuid.NewString()

	seedCommunityState(ctx, t, instanceA.busClient, instanceA.projection, serverID, channelID, userA, userB)

	// SubscriptionsOnConnect lee la foto de ActiveServers una sola vez, al
	// conectar: recién ahora que la proyección tiene el seed aplicado tiene
	// sentido abrir los sockets.
	wsA := instanceA.connectAs(t, userA)
	wsB := instanceB.connectAs(t, userB)

	clientMessageID := uuid.NewString()
	require.NoError(t, wsA.WriteJSON(realtime.MessageSendFrame{
		Type:            realtime.FrameTypeMessageSend,
		ChannelID:       channelID,
		Content:         "hola desde la instancia A",
		ClientMessageID: clientMessageID,
	}))

	// El ack vuelve directo, por el mismo socket, antes de que el mensaje
	// complete la vuelta por el bus (PLAN-SPRINT-1 §3.5: el emisor tampoco
	// tiene eco local, así que le llega el mismo message.created que a B).
	ack := readFrame(t, wsA)
	assert.Equal(t, realtime.FrameTypeMessageAck, ack["type"])
	assert.Equal(t, clientMessageID, ack["clientMessageId"])

	createdOnA := readFrame(t, wsA)
	assert.Equal(t, realtime.FrameTypeMessageCreated, createdOnA["type"])
	assert.Equal(t, "hola desde la instancia A", createdOnA["content"])

	createdOnB := readFrame(t, wsB)
	assert.Equal(t, realtime.FrameTypeMessageCreated, createdOnB["type"])
	assert.Equal(t, "hola desde la instancia A", createdOnB["content"],
		"el cliente conectado a la otra instancia también tiene que recibir el mensaje")
	assert.Equal(t, createdOnA["messageId"], createdOnB["messageId"],
		"las dos instancias tienen que ver el mismo mensaje persistido en Mongo")
}

// seedCommunityState publica los eventos reales de community (canal creado,
// dos miembros unidos) contra el broker y espera a que la proyección de
// autorización de instanceA los haya aplicado. Es asíncrono por diseño
// (SCRUM-137): la cola de la proyección es compartida y el consumer que la
// procesa puede ser cualquiera de las dos instancias.
func seedCommunityState(ctx context.Context, t *testing.T, client *pubsub.Client, proj *repository.ProjectionStore, serverID, channelID, userA, userB string) {
	t.Helper()

	publish := func(eventType string, data any) {
		event, err := pubsub.NewEnvelope(eventType, "community", data)
		require.NoError(t, err)
		require.NoError(t, client.Publish(ctx, event))
	}

	publish(bus.EventChannelCreated, bus.ChannelCreated{ChannelID: channelID, ServerID: serverID, Name: "general", Type: "text"})
	publish(bus.EventMemberJoined, bus.MemberChanged{ServerID: serverID, UserID: userA})
	publish(bus.EventMemberJoined, bus.MemberChanged{ServerID: serverID, UserID: userB})
	// Los permisos van con la membresía: community publica los dos al
	// aceptar una invitación, y sin VIEW_CHANNEL el relevo no suscribe a
	// nadie ni sin SEND_MESSAGES se puede escribir (ADR-0011).
	publish(bus.EventPermissionsChanged, bus.PermissionsChanged{
		ServerID: serverID,
		Members: []bus.MemberPermissions{
			{UserID: userA, Permissions: domain.PermissionViewChannel | domain.PermissionSendMessages},
			{UserID: userB, Permissions: domain.PermissionViewChannel | domain.PermissionSendMessages},
		},
	})

	require.Eventually(t, func() bool {
		if _, err := proj.Channel(ctx, channelID); err != nil {
			return false
		}
		activeA, err := proj.IsActiveMember(ctx, serverID, userA)
		if err != nil || !activeA {
			return false
		}
		activeB, err := proj.IsActiveMember(ctx, serverID, userB)
		if err != nil || !activeB {
			return false
		}
		// Los permisos son otro evento: esperar solo la membresía dejaría la
		// carrera adentro del test en vez de acá.
		canA, err := proj.CanViewServer(ctx, serverID, userA)
		if err != nil || !canA {
			return false
		}
		canB, err := proj.CanViewServer(ctx, serverID, userB)
		return err == nil && canB
	}, 5*time.Second, 50*time.Millisecond, "la proyección de autorización no aplicó el seed de community a tiempo")
}

// serviceInstance arma la misma cadena que cmd/server/main.go: Mongo,
// proyección, hub, bus y el mux HTTP con /ws. Es lo mínimo necesario para
// que un MessageSendFrame real recorra todo el camino.
type serviceInstance struct {
	hub        *realtime.Hub
	busClient  *pubsub.Client
	projection *repository.ProjectionStore
	messages   *repository.MessageStore
	// notifications guarda las preferencias de notificación (SCRUM-78): el test
	// lo lee para ver qué borraron los eventos de community.
	notifications *repository.NotificationSettingStore
	wsURL         string
	httpURL       string
}

// instanceOption suma algo a una instancia que no todos los tests quieren: la
// presencia manda frames a cada socket y rompería a los que esperan otros.
type instanceOption int

const withPresence instanceOption = iota

func newServiceInstance(ctx context.Context, t *testing.T, cfg config.Config, opts ...instanceOption) *serviceInstance {
	t.Helper()

	mongoClient, err := repository.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mongoClient.Disconnect(context.Background()) })

	db := mongoClient.Database(cfg.MongoDB)
	require.NoError(t, repository.EnsureIndexes(ctx, db, repository.IndexSpecs{
		repository.MessagesCollection:             repository.MessagesIndexes(),
		repository.MembershipsCollection:          repository.MembershipsIndexes(),
		repository.ReadStatesCollection:           repository.ReadStatesIndexes(),
		repository.NotificationSettingsCollection: repository.NotificationSettingsIndexes(),
		repository.BannedWordsCollection:          repository.BannedWordsIndexes(),
		repository.PresenceInstancesCollection:    repository.PresenceInstancesIndexes(),
	}))

	projection := repository.NewProjectionStore(db)
	bannedWords := repository.NewBannedWordStore(db)
	messages := repository.NewMessageStore(db)

	hub := realtime.NewHub()
	presenceStore := repository.NewPresenceStore(db)
	statuses := presence.NewService(presenceStore, discardLogger)
	tracker := presence.NewTracker(uuid.NewString(), hub, presenceStore, discardLogger, presence.WithStatuses(statuses))
	tracked := slices.Contains(opts, withPresence)
	if tracked {
		hub.OnConnectionsChanged(tracker.ConnectionsChanged)
	}
	hubCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go hub.Run(hubCtx)

	busClient, err := bus.Start(ctx, hub, projection, nil, nil, nil, discardLogger, bannedWords)
	require.NoError(t, err)
	t.Cleanup(func() { _ = busClient.Close() })

	publisher := bus.NewPublisher(busClient)
	if tracked {
		statuses.SetPublisher(publisher)
		trackerCtx, stopTracker := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			tracker.Run(trackerCtx)
		}()
		t.Cleanup(func() {
			stopTracker()
			<-done
		})
	}
	sendHandler := transport.NewMessageSendHandler(projection, messages, publisher, discardLogger,
		transport.WithMentions(projection))
	// Las preferencias, cableadas igual que en main.go: sin la opción el GET de
	// no leídos las ignora sin fallar, y el test no lo notaría.
	notifications := repository.NewNotificationSettingStore(db)
	readStates := transport.NewReadStates(projection, messages, repository.NewReadStateStore(db), publisher, discardLogger,
		transport.WithNotificationSettings(notifications))
	notificationSettings := transport.NewNotificationSettings(projection, notifications, publisher, discardLogger)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", transport.WebSocket(hub,
		transport.NewSubscriptionsOnConnect(projection, discardLogger),
		sendHandler, discardLogger, cfg.MaxMessageLength, ""))
	mux.HandleFunc("GET /api/v1/channels/{channelId}/messages",
		transport.Messages(projection, messages, discardLogger))
	mux.HandleFunc("PUT /channels/{channelId}/read", readStates.MarkRead)
	mux.HandleFunc("GET /users/me/unread", readStates.Unread)
	mux.HandleFunc("GET /users/me/notification-settings", notificationSettings.List)
	mux.HandleFunc("PUT /users/me/notification-settings/servers/{serverId}", notificationSettings.PutServer)
	mux.HandleFunc("DELETE /users/me/notification-settings/servers/{serverId}", notificationSettings.DeleteServer)
	mux.HandleFunc("PUT /users/me/notification-settings/channels/{channelId}", notificationSettings.PutChannel)
	mux.HandleFunc("DELETE /users/me/notification-settings/channels/{channelId}", notificationSettings.DeleteChannel)
	mux.HandleFunc("PATCH /channels/{channelId}/messages/{messageId}",
		transport.EditMessage(projection, messages, publisher, cfg.MaxMessageLength, discardLogger,
			transport.WithEditMentions(projection)))
	mux.HandleFunc("DELETE /channels/{channelId}/messages/{messageId}",
		transport.DeleteMessage(projection, messages, publisher, discardLogger))
	mux.HandleFunc("PUT /channels/{channelId}/messages/{messageId}/reactions/{emoji}",
		transport.AddReaction(projection, messages, publisher, discardLogger))
	mux.HandleFunc("DELETE /channels/{channelId}/messages/{messageId}/reactions/{emoji}",
		transport.RemoveReaction(projection, messages, publisher, discardLogger))

	mux.HandleFunc("GET /servers/{serverId}/presence", transport.ServerPresence(projection, presenceStore, discardLogger))
	mux.HandleFunc("PUT /users/me/presence", transport.SetPresence(statuses, discardLogger))

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	return &serviceInstance{
		hub:        hub,
		busClient:  busClient,
		projection: projection,
		messages:   messages,

		notifications: notifications,
		wsURL:         "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws",
		httpURL:       srv.URL,
	}
}

func (s *serviceInstance) connectAs(t *testing.T, userID string) *websocket.Conn {
	t.Helper()

	conn, resp, err := websocket.DefaultDialer.Dial(s.wsURL, http.Header{"X-User-Id": []string{userID}})
	if resp != nil {
		defer func() { _ = resp.Body.Close() }()
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func readFrame(t *testing.T, conn *websocket.Conn) map[string]any {
	t.Helper()

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, payload, err := conn.ReadMessage()
	require.NoError(t, err)

	var frame map[string]any
	require.NoError(t, json.Unmarshal(payload, &frame))
	return frame
}

// TestIntegration_AbruptDisconnect_SystemRemainsStableAndMessageIsPersisted
// prueba §5.3 del protocolo: cortar la conexión WebSocket en mitad de la
// sesión (sin close frame, como si cayera la red) no traba el hub ni impide
// que otros clientes sigan enviando mensajes; el mensaje enviado después de
// la desconexión queda en Mongo y el cliente reconectado puede recuperarlo
// via ?after=<último messageId conocido>.
func TestIntegration_AbruptDisconnect_SystemRemainsStableAndMessageIsPersisted(t *testing.T) {
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctx := context.Background()
	suffix := uuid.NewString()[:8]

	mongoContainer, err := tcmongodb.Run(ctx, "mongo:7")
	require.NoError(t, err)
	t.Cleanup(func() { _ = mongoContainer.Terminate(ctx) })

	rabbitContainer, err := tcrabbitmq.Run(ctx, "rabbitmq:4-management")
	require.NoError(t, err)
	t.Cleanup(func() { _ = rabbitContainer.Terminate(ctx) })

	mongoURI, err := mongoContainer.ConnectionString(ctx)
	require.NoError(t, err)
	amqpURL, err := rabbitContainer.AmqpURL(ctx)
	require.NoError(t, err)

	t.Setenv("SERVICE_NAME", "chat")
	t.Setenv("RABBITMQ_URL", amqpURL)
	t.Setenv("RABBITMQ_EXCHANGE", "discordia.events.chat-itest-"+suffix)
	t.Setenv("RABBITMQ_DEAD_LETTER_EXCHANGE", "discordia.events.chat-itest-"+suffix+".dlx")

	cfg := config.Config{
		MongoURI:                    mongoURI,
		MongoDB:                     "discordia_chat_itest_" + suffix,
		MongoMaxPoolSize:            20,
		MongoConnectTimeout:         10 * time.Second,
		MongoServerSelectionTimeout: 10 * time.Second,
		MongoOperationTimeout:       10 * time.Second,
		MaxMessageLength:            2000,
	}

	instance := newServiceInstance(ctx, t, cfg)

	serverID := uuid.NewString()
	channelID := uuid.NewString()
	userA := uuid.NewString()
	userB := uuid.NewString()

	seedCommunityState(ctx, t, instance.busClient, instance.projection, serverID, channelID, userA, userB)

	wsA := instance.connectAs(t, userA)
	wsB := instance.connectAs(t, userB)

	// Primer mensaje: confirma que B está suscripto y recibe normalmente.
	msg1ID := uuid.NewString()
	require.NoError(t, wsA.WriteJSON(realtime.MessageSendFrame{
		Type:            realtime.FrameTypeMessageSend,
		ChannelID:       channelID,
		Content:         "primer mensaje",
		ClientMessageID: msg1ID,
	}))
	ack1 := readFrame(t, wsA)
	assert.Equal(t, realtime.FrameTypeMessageAck, ack1["type"])
	readFrame(t, wsA) // message.created para A
	readFrame(t, wsB) // message.created para B — confirma que está suscripto

	// B se desconecta de forma abrupta: cierra la conexión TCP sin enviar un
	// close frame WebSocket, como lo haría una caída de red.
	require.NoError(t, wsB.Close())

	require.Eventually(t, func() bool {
		return !instance.hub.HasUser(userB)
	}, 5*time.Second, 50*time.Millisecond,
		"el hub debe limpiar el slot de userB cuando la conexión se cierra")

	// A envía un segundo mensaje con B desconectado: el hub no debe trabarse
	// ni entrar en pánico intentando entregar al slot vacío de B.
	msg2ID := uuid.NewString()
	require.NoError(t, wsA.WriteJSON(realtime.MessageSendFrame{
		Type:            realtime.FrameTypeMessageSend,
		ChannelID:       channelID,
		Content:         "segundo mensaje, B desconectado",
		ClientMessageID: msg2ID,
	}))

	ack2 := readFrame(t, wsA)
	assert.Equal(t, realtime.FrameTypeMessageAck, ack2["type"])
	assert.Equal(t, msg2ID, ack2["clientMessageId"])

	created2 := readFrame(t, wsA)
	assert.Equal(t, realtime.FrameTypeMessageCreated, created2["type"])

	// Ambos mensajes están en Mongo: cuando B reconecte puede recuperar el
	// segundo via GET /api/v1/channels/{channelId}/messages?after=<msg1ID>.
	msgs, _, err := instance.messages.GetHistory(ctx, channelID, nil, 10)
	require.NoError(t, err)
	assert.Len(t, msgs, 2, "ambos mensajes deben quedar persistidos en Mongo")

	// CA 2: B reconecta y llama al endpoint con ?after=<messageId del primer mensaje>.
	// El messageId del servidor está en el ack (no el clientMessageId).
	msg1ServerID, ok := ack1["messageId"].(string)
	require.True(t, ok, "ack debe incluir el messageId asignado por el servidor")

	req, err := http.NewRequest(http.MethodGet,
		instance.httpURL+"/api/v1/channels/"+channelID+"/messages?after="+msg1ServerID,
		nil)
	require.NoError(t, err)
	req.Header.Set("X-User-Id", userB)

	httpResp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer httpResp.Body.Close()
	require.Equal(t, http.StatusOK, httpResp.StatusCode)

	var afterBody struct {
		Data []struct {
			MessageID string `json:"messageId"`
			Content   string `json:"content"`
		} `json:"data"`
		HasMore bool `json:"hasMore"`
	}
	require.NoError(t, json.NewDecoder(httpResp.Body).Decode(&afterBody))
	require.Len(t, afterBody.Data, 1, "B debe recuperar exactamente el mensaje enviado durante la desconexión")
	assert.Equal(t, "segundo mensaje, B desconectado", afterBody.Data[0].Content)
	assert.False(t, afterBody.HasMore)

	// No hay mensajes después del segundo: ?after=<msg2 messageId> devuelve vacío.
	req2, err := http.NewRequest(http.MethodGet,
		instance.httpURL+"/api/v1/channels/"+channelID+"/messages?after="+afterBody.Data[0].MessageID,
		nil)
	require.NoError(t, err)
	req2.Header.Set("X-User-Id", userB)

	httpResp2, err := http.DefaultClient.Do(req2)
	require.NoError(t, err)
	defer httpResp2.Body.Close()
	require.Equal(t, http.StatusOK, httpResp2.StatusCode)

	var emptyBody struct {
		Data    []any `json:"data"`
		HasMore bool  `json:"hasMore"`
	}
	require.NoError(t, json.NewDecoder(httpResp2.Body).Decode(&emptyBody))
	assert.Empty(t, emptyBody.Data, "no debe haber mensajes después del segundo")
	assert.False(t, emptyBody.HasMore)
}

// TestIntegration_ReadStateReachesTheOtherSessionOnAnotherInstance prueba el
// CA1 de SCRUM-76 entre réplicas: el usuario tiene una sesión en cada instancia
// y marca un canal contra una; la otra sesión pierde el indicador sin recargar.
//
// Es el test que protege la cola por instancia de chat.read-state.updated. Con
// una cola compartida el evento lo consumiría una sola réplica y una de las dos
// sesiones no recibiría nada. Con una sola instancia no se notaría.
func TestIntegration_ReadStateReachesTheOtherSessionOnAnotherInstance(t *testing.T) {
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctx := context.Background()
	suffix := uuid.NewString()[:8]

	mongoContainer, err := tcmongodb.Run(ctx, "mongo:7")
	require.NoError(t, err)
	t.Cleanup(func() { _ = mongoContainer.Terminate(ctx) })

	rabbitContainer, err := tcrabbitmq.Run(ctx, "rabbitmq:4-management")
	require.NoError(t, err)
	t.Cleanup(func() { _ = rabbitContainer.Terminate(ctx) })

	mongoURI, err := mongoContainer.ConnectionString(ctx)
	require.NoError(t, err)
	amqpURL, err := rabbitContainer.AmqpURL(ctx)
	require.NoError(t, err)

	t.Setenv("SERVICE_NAME", "chat")
	t.Setenv("RABBITMQ_URL", amqpURL)
	t.Setenv("RABBITMQ_EXCHANGE", "discordia.events.chat-itest-"+suffix)
	t.Setenv("RABBITMQ_DEAD_LETTER_EXCHANGE", "discordia.events.chat-itest-"+suffix+".dlx")

	cfg := config.Config{
		MongoURI:                    mongoURI,
		MongoDB:                     "discordia_chat_itest_" + suffix,
		MongoMaxPoolSize:            20,
		MongoConnectTimeout:         10 * time.Second,
		MongoServerSelectionTimeout: 10 * time.Second,
		MongoOperationTimeout:       10 * time.Second,
		MaxMessageLength:            2000,
	}
	instanceA := newServiceInstance(ctx, t, cfg)
	instanceB := newServiceInstance(ctx, t, cfg)

	serverID := uuid.NewString()
	channelID := uuid.NewString()
	reader := uuid.NewString()
	author := uuid.NewString()
	seedCommunityState(ctx, t, instanceA.busClient, instanceA.projection, serverID, channelID, reader, author)

	// El mensaje se guarda directo: un envío por WebSocket les llevaría también
	// un message.created a los sockets, y acá solo importa el frame de lectura.
	stored, _, err := instanceA.messages.Create(ctx, domain.NewMessage(domain.Message{
		ChannelID:       channelID,
		ServerID:        serverID,
		AuthorID:        author,
		Content:         "para leer",
		ClientMessageID: uuid.NewString(),
	}, time.Now()))
	require.NoError(t, err)

	sessionOnA := instanceA.connectAs(t, reader)
	sessionOnB := instanceB.connectAs(t, reader)
	// El dial vuelve antes de que el hub registre la conexión, y SendToUser solo
	// le llega a las registradas.
	require.Eventually(t, func() bool {
		return instanceA.hub.HasUser(reader) && instanceB.hub.HasUser(reader)
	}, 5*time.Second, 20*time.Millisecond)

	req, err := http.NewRequestWithContext(ctx, http.MethodPut,
		instanceA.httpURL+"/channels/"+channelID+"/read",
		strings.NewReader(`{"messageId":"`+stored.ID+`"}`))
	require.NoError(t, err)
	req.Header.Set("X-User-Id", reader)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var frameReadAt any
	for name, session := range map[string]*websocket.Conn{"instancia A": sessionOnA, "instancia B": sessionOnB} {
		frame := readFrame(t, session)
		assert.Equal(t, realtime.FrameTypeReadStateUpdated, frame["type"], name)
		assert.Equal(t, reader, frame["userId"], name)
		states, ok := frame["states"].([]any)
		require.True(t, ok, "%s: got = %v, want a list of states", name, frame["states"])
		require.Len(t, states, 1, name)
		state, ok := states[0].(map[string]any)
		require.True(t, ok, name)
		assert.Equal(t, channelID, state["channelId"], name)
		assert.Equal(t, serverID, state["serverId"], name)
		assert.Equal(t, stored.ID, state["lastReadMessageId"], name)
		frameReadAt = state["lastReadAt"]
	}

	// Una sesión que se perdió el frame se pone al día con este GET al reconectar.
	// El cliente compara una fecha con la otra, así que el mismo avance tiene que
	// dar la misma fecha por los dos caminos, ya guardado en Mongo.
	unreadReq, err := http.NewRequestWithContext(ctx, http.MethodGet, instanceB.httpURL+"/users/me/unread", nil)
	require.NoError(t, err)
	unreadReq.Header.Set("X-User-Id", reader)
	unreadResp, err := http.DefaultClient.Do(unreadReq)
	require.NoError(t, err)
	defer func() { _ = unreadResp.Body.Close() }()
	require.Equal(t, http.StatusOK, unreadResp.StatusCode)
	var unread struct {
		Data []map[string]any `json:"data"`
	}
	require.NoError(t, json.NewDecoder(unreadResp.Body).Decode(&unread))
	require.Len(t, unread.Data, 1)
	assert.Equal(t, frameReadAt, unread.Data[0]["lastReadAt"],
		"got a different date than the frame for the same read")
	assert.Equal(t, stored.CreatedAt.Format(time.RFC3339Nano), unread.Data[0]["lastMessageAt"])
}

// TestIntegration_EditReachesTheOtherInstance prueba el CA3 de SCRUM-44 entre
// réplicas: el autor edita contra una instancia y un cliente conectado a OTRA
// recibe message.updated sin recargar.
//
// Es el test que protege la cola por instancia de chat.message.updated. Con una
// cola compartida el evento lo consumiría una sola réplica y el cliente de la
// otra no vería nada, sin ningún error. Con una sola instancia no se notaría.
func TestIntegration_EditReachesTheOtherInstance(t *testing.T) {
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctx := context.Background()
	suffix := uuid.NewString()[:8]

	mongoContainer, err := tcmongodb.Run(ctx, "mongo:7")
	require.NoError(t, err)
	t.Cleanup(func() { _ = mongoContainer.Terminate(ctx) })

	rabbitContainer, err := tcrabbitmq.Run(ctx, "rabbitmq:4-management")
	require.NoError(t, err)
	t.Cleanup(func() { _ = rabbitContainer.Terminate(ctx) })

	mongoURI, err := mongoContainer.ConnectionString(ctx)
	require.NoError(t, err)
	amqpURL, err := rabbitContainer.AmqpURL(ctx)
	require.NoError(t, err)

	t.Setenv("SERVICE_NAME", "chat")
	t.Setenv("RABBITMQ_URL", amqpURL)
	t.Setenv("RABBITMQ_EXCHANGE", "discordia.events.chat-itest-"+suffix)
	t.Setenv("RABBITMQ_DEAD_LETTER_EXCHANGE", "discordia.events.chat-itest-"+suffix+".dlx")

	cfg := config.Config{
		MongoURI:                    mongoURI,
		MongoDB:                     "discordia_chat_itest_" + suffix,
		MongoMaxPoolSize:            20,
		MongoConnectTimeout:         10 * time.Second,
		MongoServerSelectionTimeout: 10 * time.Second,
		MongoOperationTimeout:       10 * time.Second,
		MaxMessageLength:            2000,
	}
	instanceA := newServiceInstance(ctx, t, cfg)
	instanceB := newServiceInstance(ctx, t, cfg)

	serverID := uuid.NewString()
	channelID := uuid.NewString()
	author := uuid.NewString()
	viewer := uuid.NewString()
	seedCommunityState(ctx, t, instanceA.busClient, instanceA.projection, serverID, channelID, author, viewer)

	// Se guarda directo: un envío por WebSocket les llevaría también un
	// message.created a los sockets, y acá solo importa el frame de la edición.
	stored, _, err := instanceA.messages.Create(ctx, domain.NewMessage(domain.Message{
		ChannelID:       channelID,
		ServerID:        serverID,
		AuthorID:        author,
		Content:         "original",
		ClientMessageID: uuid.NewString(),
	}, time.Now()))
	require.NoError(t, err)

	authorSession := instanceA.connectAs(t, author)
	viewerSession := instanceB.connectAs(t, viewer)
	// El dial vuelve antes de que el hub registre la conexión.
	require.Eventually(t, func() bool {
		return instanceA.hub.HasUser(author) && instanceB.hub.HasUser(viewer)
	}, 5*time.Second, 20*time.Millisecond)

	patch := func(instance *serviceInstance, userID, content string) *http.Response {
		req, err := http.NewRequestWithContext(ctx, http.MethodPatch,
			instance.httpURL+"/channels/"+channelID+"/messages/"+stored.ID,
			strings.NewReader(`{"content":"`+content+`"}`))
		require.NoError(t, err)
		req.Header.Set("X-User-Id", userID)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		t.Cleanup(func() { _ = resp.Body.Close() })
		return resp
	}

	// Otro usuario del servidor no puede editar lo del autor (CA2), y su intento
	// no le llega a nadie: ningún frame antes del de la edición verdadera.
	forbidden := patch(instanceB, viewer, "pisado")
	defer func() { _ = forbidden.Body.Close() }()
	require.Equal(t, http.StatusForbidden, forbidden.StatusCode)

	resp := patch(instanceA, author, "corregido")
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var frameEditedAt any
	for name, session := range map[string]*websocket.Conn{"autor en la instancia A": authorSession, "lector en la instancia B": viewerSession} {
		frame := readFrame(t, session)
		assert.Equal(t, realtime.FrameTypeMessageUpdated, frame["type"], name)
		assert.Equal(t, stored.ID, frame["messageId"], name)
		assert.Equal(t, channelID, frame["channelId"], name)
		assert.Equal(t, serverID, frame["serverId"], name)
		assert.Equal(t, author, frame["authorId"], name)
		assert.Equal(t, "corregido", frame["content"], name, "the first frame has to be the real edit, not the rejected one")
		frameEditedAt = frame["editedAt"]
	}

	// Una sesión que se perdió el frame se pone al día con el historial. El
	// cliente compara las fechas como instantes, así que el mismo cambio tiene
	// que dar la misma fecha por los dos caminos.
	histReq, err := http.NewRequestWithContext(ctx, http.MethodGet, instanceB.httpURL+"/api/v1/channels/"+channelID+"/messages", nil)
	require.NoError(t, err)
	histReq.Header.Set("X-User-Id", viewer)
	histResp, err := http.DefaultClient.Do(histReq)
	require.NoError(t, err)
	defer func() { _ = histResp.Body.Close() }()
	require.Equal(t, http.StatusOK, histResp.StatusCode)
	var history struct {
		Data []map[string]any `json:"data"`
	}
	require.NoError(t, json.NewDecoder(histResp.Body).Decode(&history))
	require.Len(t, history.Data, 1)
	assert.Equal(t, "corregido", history.Data[0]["content"])
	assert.Equal(t, frameEditedAt, history.Data[0]["editedAt"], "got a different date than the frame for the same edit")
}

func TestIntegration_ServerDeleted_NoticesClientsAndCleansProjection(t *testing.T) {
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctx := context.Background()
	suffix := uuid.NewString()[:8]

	mongoContainer, err := tcmongodb.Run(ctx, "mongo:7")
	require.NoError(t, err)
	t.Cleanup(func() { _ = mongoContainer.Terminate(ctx) })

	rabbitContainer, err := tcrabbitmq.Run(ctx, "rabbitmq:4-management")
	require.NoError(t, err)
	t.Cleanup(func() { _ = rabbitContainer.Terminate(ctx) })

	mongoURI, err := mongoContainer.ConnectionString(ctx)
	require.NoError(t, err)
	amqpURL, err := rabbitContainer.AmqpURL(ctx)
	require.NoError(t, err)

	t.Setenv("SERVICE_NAME", "chat")
	t.Setenv("RABBITMQ_URL", amqpURL)
	t.Setenv("RABBITMQ_EXCHANGE", "discordia.events.chat-itest-"+suffix)
	t.Setenv("RABBITMQ_DEAD_LETTER_EXCHANGE", "discordia.events.chat-itest-"+suffix+".dlx")

	cfg := config.Config{
		MongoURI:                    mongoURI,
		MongoDB:                     "discordia_chat_itest_" + suffix,
		MongoMaxPoolSize:            20,
		MongoConnectTimeout:         10 * time.Second,
		MongoServerSelectionTimeout: 10 * time.Second,
		MongoOperationTimeout:       10 * time.Second,
		MaxMessageLength:            2000,
	}

	instanceA := newServiceInstance(ctx, t, cfg)
	instanceB := newServiceInstance(ctx, t, cfg)

	serverID := uuid.NewString()
	channelID := uuid.NewString()

	userA := uuid.NewString()
	userB := uuid.NewString()

	seedCommunityState(ctx, t, instanceA.busClient, instanceA.projection, serverID, channelID, userA, userB)

	messageA := domain.NewMessage(domain.Message{
		ChannelID: channelID, ServerID: serverID, AuthorID: userA, Content: "mensaje del servidor",
		ClientMessageID: uuid.NewString(),
	}, time.Now())
	_, created, err := instanceA.messages.Create(ctx, messageA)
	require.NoError(t, err)
	require.True(t, created)

	otherServerID := uuid.NewString()
	otherChannelID := uuid.NewString()
	messageB := domain.NewMessage(domain.Message{
		ChannelID: otherChannelID, ServerID: otherServerID, AuthorID: userB, Content: "mensaje de otro servidor",
		ClientMessageID: uuid.NewString(),
	}, time.Now())
	_, created, err = instanceA.messages.Create(ctx, messageB)
	require.NoError(t, err)
	require.True(t, created)

	wsA := instanceA.connectAs(t, userA)
	wsB := instanceB.connectAs(t, userB)

	// Publicar evento community.server.delete
	event, err := pubsub.NewEnvelope(bus.EventServerDeleted, "community", bus.ServerDeleted{ServerID: serverID})
	require.NoError(t, err)
	require.NoError(t, instanceA.busClient.Publish(ctx, event))

	// Ambos clientes reciben el frame invalidate de servers
	frameA := readFrame(t, wsA)
	assert.Equal(t, realtime.FrameTypeInvalidate, frameA["type"])
	assert.Equal(t, serverID, frameA["serverId"])
	assert.Equal(t, []any{"server", "servers"}, frameA["resources"])

	frameB := readFrame(t, wsB)
	assert.Equal(t, realtime.FrameTypeInvalidate, frameB["type"])
	assert.Equal(t, serverID, frameB["serverId"])
	assert.Equal(t, []any{"server", "servers"}, frameB["resources"])

	// La proyección en ambas instancias (que comparten Mongo) debe tener el servidor eliminado
	require.Eventually(t, func() bool {
		_, errA := instanceA.projection.Channel(ctx, channelID)
		activeA, _ := instanceA.projection.IsActiveMember(ctx, serverID, userA)
		_, errB := instanceB.projection.Channel(ctx, channelID)
		activeB, _ := instanceB.projection.IsActiveMember(ctx, serverID, userB)
		_, messageErr := instanceA.messages.Find(ctx, channelID, messageA.ID)
		return errors.Is(errA, domain.ErrChannelNotFound) && !activeA &&
			errors.Is(errB, domain.ErrChannelNotFound) && !activeB &&
			errors.Is(messageErr, domain.ErrMessageNotFound)
	}, 5*time.Second, 50*time.Millisecond, "el servidor y sus mensajes deben desaparecer de la proyección")
	otherMessage, err := instanceA.messages.Find(ctx, otherChannelID, messageB.ID)
	require.NoError(t, err)
	assert.Equal(t, messageB, otherMessage, "los mensajes de otros servidores deben conservarse")
}

// TestIntegration_DeleteReachesTheOtherInstance prueba SCRUM-45 entre réplicas:
// el autor borra en una instancia y un cliente conectado a OTRA recibe
// message.deleted (CA1); un tercero sin MANAGE_MESSAGES recibe 403 (CA3); un
// moderador borra un mensaje ajeno (CA2); el historial ya no los trae, y el id
// borrado sigue sirviendo de ancla para resincronizar.
//
// Protege la cola por instancia de chat.message.deleted: con una compartida el
// borrado le llegaría a una sola réplica.
func TestIntegration_DeleteReachesTheOtherInstance(t *testing.T) {
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctx := context.Background()
	suffix := uuid.NewString()[:8]

	mongoContainer, err := tcmongodb.Run(ctx, "mongo:7")
	require.NoError(t, err)
	t.Cleanup(func() { _ = mongoContainer.Terminate(ctx) })

	rabbitContainer, err := tcrabbitmq.Run(ctx, "rabbitmq:4-management")
	require.NoError(t, err)
	t.Cleanup(func() { _ = rabbitContainer.Terminate(ctx) })

	mongoURI, err := mongoContainer.ConnectionString(ctx)
	require.NoError(t, err)
	amqpURL, err := rabbitContainer.AmqpURL(ctx)
	require.NoError(t, err)

	t.Setenv("SERVICE_NAME", "chat")
	t.Setenv("RABBITMQ_URL", amqpURL)
	t.Setenv("RABBITMQ_EXCHANGE", "discordia.events.chat-itest-"+suffix)
	t.Setenv("RABBITMQ_DEAD_LETTER_EXCHANGE", "discordia.events.chat-itest-"+suffix+".dlx")

	cfg := config.Config{
		MongoURI:                    mongoURI,
		MongoDB:                     "discordia_chat_itest_" + suffix,
		MongoMaxPoolSize:            20,
		MongoConnectTimeout:         10 * time.Second,
		MongoServerSelectionTimeout: 10 * time.Second,
		MongoOperationTimeout:       10 * time.Second,
		MaxMessageLength:            2000,
	}

	instanceA := newServiceInstance(ctx, t, cfg)
	instanceB := newServiceInstance(ctx, t, cfg)

	serverID := uuid.NewString()
	channelID := uuid.NewString()
	author := uuid.NewString()
	viewer := uuid.NewString()
	seedCommunityState(ctx, t, instanceA.busClient, instanceA.projection, serverID, channelID, author, viewer)

	store := func(content string, at time.Time) domain.Message {
		m, _, err := instanceA.messages.Create(ctx, domain.NewMessage(domain.Message{
			ChannelID: channelID, ServerID: serverID, AuthorID: author, Content: content, ClientMessageID: uuid.NewString(),
		}, at))
		require.NoError(t, err)
		return m
	}
	base := time.Now().Add(-time.Hour)
	first := store("primero", base)
	second := store("segundo", base.Add(time.Minute))
	third := store("tercero", base.Add(2*time.Minute))

	authorSession := instanceA.connectAs(t, author)
	viewerSession := instanceB.connectAs(t, viewer)
	require.Eventually(t, func() bool {
		return instanceA.hub.HasUser(author) && instanceB.hub.HasUser(viewer)
	}, 5*time.Second, 20*time.Millisecond)

	del := func(instance *serviceInstance, userID, messageID string) int {
		req, err := http.NewRequestWithContext(ctx, http.MethodDelete,
			instance.httpURL+"/channels/"+channelID+"/messages/"+messageID, nil)
		require.NoError(t, err)
		req.Header.Set("X-User-Id", userID)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	// The permission change of CA2 also sends `invalidate` notices (ADR-0017): they are skipped
	// here and counted, so the test can check the viewer was told to reload its permissions.
	invalidates := map[*websocket.Conn][]map[string]any{}
	nextNonInvalidate := func(session *websocket.Conn) map[string]any {
		t.Helper()
		for {
			frame := readFrame(t, session)
			if frame["type"] != realtime.FrameTypeInvalidate {
				return frame
			}
			invalidates[session] = append(invalidates[session], frame)
		}
	}
	expectDeleted := func(messageID string) {
		t.Helper()
		for name, session := range map[string]*websocket.Conn{"autor en la instancia A": authorSession, "lector en la instancia B": viewerSession} {
			frame := nextNonInvalidate(session)
			assert.Equal(t, realtime.FrameTypeMessageDeleted, frame["type"], name)
			assert.Equal(t, messageID, frame["messageId"], name+": the next frame must be this delete, not a refused or retried one")
			assert.Equal(t, channelID, frame["channelId"], name)
			assert.NotContains(t, frame, "content", name+": a deleted message never travels with its text")
		}
	}

	// CA3: el lector no tiene MANAGE_MESSAGES y el mensaje no es suyo.
	require.Equal(t, http.StatusForbidden, del(instanceB, viewer, first.ID))

	// CA1: el autor borra lo suyo en A y la otra instancia se entera.
	require.Equal(t, http.StatusNoContent, del(instanceA, author, second.ID))
	expectDeleted(second.ID)
	// Un reintento no vuelve a avisar: el próximo frame tiene que ser el del moderador.
	require.Equal(t, http.StatusNoContent, del(instanceA, author, second.ID))

	// CA2: el lector pasa a moderar y borra un mensaje ajeno desde B.
	event, err := pubsub.NewEnvelope(bus.EventPermissionsChanged, "community", bus.PermissionsChanged{
		ServerID: serverID,
		Members: []bus.MemberPermissions{{
			UserID:      viewer,
			Permissions: domain.PermissionViewChannel | domain.PermissionSendMessages | domain.PermissionManageMessages,
		}},
	})
	require.NoError(t, err)
	require.NoError(t, instanceA.busClient.Publish(ctx, event))
	require.Eventually(t, func() bool {
		member, err := instanceB.projection.MemberAccess(ctx, serverID, viewer)
		return err == nil && domain.HasPermission(member.Permissions, domain.PermissionManageMessages)
	}, 5*time.Second, 50*time.Millisecond, "the projection did not apply MANAGE_MESSAGES in time")
	require.Equal(t, http.StatusNoContent, del(instanceB, viewer, first.ID))
	expectDeleted(first.ID)
	// The viewer's open screen learns that its permissions changed: that notice is what makes the
	// client show "Eliminar" on messages of others without reloading.
	// It goes through another queue, so it may arrive before or after the delete: look at what was
	// skipped and, if it is not there yet, keep reading until it comes (readFrame times out at 5 s).
	hasPermissionsNotice := func(frames []map[string]any) bool {
		for _, frame := range frames {
			resources, _ := frame["resources"].([]any)
			for _, r := range resources {
				if r == realtime.ResourcePermissions {
					return true
				}
			}
		}
		return false
	}
	for !hasPermissionsNotice(invalidates[viewerSession]) {
		frame := readFrame(t, viewerSession)
		require.Equal(t, realtime.FrameTypeInvalidate, frame["type"],
			"the viewer has to be told to reload its permissions after becoming a moderator")
		invalidates[viewerSession] = append(invalidates[viewerSession], frame)
	}

	history := func(query string) []string {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, instanceB.httpURL+"/api/v1/channels/"+channelID+"/messages"+query, nil)
		require.NoError(t, err)
		req.Header.Set("X-User-Id", viewer)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		require.Equal(t, http.StatusOK, resp.StatusCode, "query %q", query)
		var page struct {
			Data []map[string]any `json:"data"`
		}
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&page))
		out := make([]string, len(page.Data))
		for i, m := range page.Data {
			out[i] = m["messageId"].(string)
		}
		return out
	}
	assert.Equal(t, []string{third.ID}, history(""), "the history no longer brings deleted messages")
	assert.Equal(t, []string{third.ID}, history("?after="+second.ID),
		"a deleted message still works as the anchor of a reconnection")
}

// TestIntegration_PresenceCrossesInstances recorre los criterios de SCRUM-27
// con cada usuario conectado a una instancia distinta.
func TestIntegration_PresenceCrossesInstances(t *testing.T) {
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctx := context.Background()
	suffix := uuid.NewString()[:8]

	mongoContainer, err := tcmongodb.Run(ctx, "mongo:7")
	require.NoError(t, err)
	t.Cleanup(func() { _ = mongoContainer.Terminate(ctx) })

	rabbitContainer, err := tcrabbitmq.Run(ctx, "rabbitmq:4-management")
	require.NoError(t, err)
	t.Cleanup(func() { _ = rabbitContainer.Terminate(ctx) })

	mongoURI, err := mongoContainer.ConnectionString(ctx)
	require.NoError(t, err)
	amqpURL, err := rabbitContainer.AmqpURL(ctx)
	require.NoError(t, err)

	t.Setenv("SERVICE_NAME", "chat")
	t.Setenv("RABBITMQ_URL", amqpURL)
	t.Setenv("RABBITMQ_EXCHANGE", "discordia.events.chat-itest-"+suffix)
	t.Setenv("RABBITMQ_DEAD_LETTER_EXCHANGE", "discordia.events.chat-itest-"+suffix+".dlx")

	cfg := config.Config{
		MongoURI:                    mongoURI,
		MongoDB:                     "discordia_chat_itest_" + suffix,
		MongoMaxPoolSize:            20,
		MongoConnectTimeout:         10 * time.Second,
		MongoServerSelectionTimeout: 10 * time.Second,
		MongoOperationTimeout:       10 * time.Second,
		MaxMessageLength:            2000,
	}
	instanceA := newServiceInstance(ctx, t, cfg, withPresence)
	instanceB := newServiceInstance(ctx, t, cfg, withPresence)

	serverID := uuid.NewString()
	userA := uuid.NewString()
	userB := uuid.NewString()
	seedCommunityState(ctx, t, instanceA.busClient, instanceA.projection, serverID, uuid.NewString(), userA, userB)

	watcher := instanceB.connectAs(t, userB)
	// waitStatus lee los frames del observador hasta el que le toca a userA.
	// Los propios de userB se saltean.
	waitStatus := func(want string) {
		t.Helper()
		for {
			frame := readFrame(t, watcher)
			if frame["type"] != realtime.FrameTypePresence || frame["userId"] != userA {
				continue
			}
			assert.Equal(t, want, frame["status"])
			return
		}
	}
	setManual := func(body string) {
		t.Helper()
		// Por la otra instancia: el PUT puede caer en cualquiera.
		req, err := http.NewRequest(http.MethodPut, instanceB.httpURL+"/users/me/presence", strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("X-User-Id", userA)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusNoContent, resp.StatusCode)
	}

	subject := instanceA.connectAs(t, userA)
	waitStatus("online")

	require.NoError(t, subject.WriteJSON(map[string]any{"type": "presence.activity", "idle": true}))
	waitStatus("idle")
	require.NoError(t, subject.WriteJSON(map[string]any{"type": "presence.activity", "idle": false}))
	waitStatus("online")

	setManual(`{"manual":"dnd"}`)
	waitStatus("dnd")
	setManual(`{"manual":"invisible"}`)
	waitStatus("offline")
	setManual(`{"manual":null}`)
	waitStatus("online")

	// El estado de userB pudo no haberse guardado todavía: la primera escritura
	// crea la colección y tarda, así que se espera a que el snapshot lo traiga.
	want := map[string]string{userA: "online", userB: "online"}
	require.Eventually(t, func() bool {
		return maps.Equal(want, presenceSnapshot(t, instanceB, serverID, userB))
	}, 5*time.Second, 50*time.Millisecond, "el snapshot no trajo a los dos conectados")

	require.NoError(t, subject.Close())
	waitStatus("offline")
}

// presenceSnapshot pide GET /servers/{serverId}/presence y devuelve el estado
// por usuario. Devuelve nil si el pedido falla, para poder reintentarlo.
func presenceSnapshot(t *testing.T, instance *serviceInstance, serverID, userID string) map[string]string {
	t.Helper()

	req, err := http.NewRequest(http.MethodGet, instance.httpURL+"/servers/"+serverID+"/presence", nil)
	require.NoError(t, err)
	req.Header.Set("X-User-Id", userID)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil
	}
	defer func() { _ = resp.Body.Close() }()

	var body struct {
		Data []struct {
			UserID string `json:"userId"`
			Status string `json:"status"`
		} `json:"data"`
	}
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&body) != nil {
		return nil
	}
	statuses := make(map[string]string, len(body.Data))
	for _, member := range body.Data {
		statuses[member.UserID] = member.Status
	}
	return statuses
}
