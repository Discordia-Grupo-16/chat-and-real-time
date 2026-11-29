package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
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
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// TestIntegration_MentionReachesTheMentionedUserOnTheOtherInstance prueba
// SCRUM-47 de punta a punta con dos instancias reales. El autor escribe en A;
// el mencionado y alguien que no lo es miran desde B.
//
//   - CA1: el mencionado recibe el frame `mention`, después del mensaje, y el
//     otro no.
//   - CA4: sin MENTION_EVERYONE, @everyone queda como texto y no avisa a nadie.
//   - CA3: con el permiso, @everyone avisa a todos.
//   - El historial trae las menciones, y editar las recalcula sin avisar.
//
// También mira el `mentionCount` de `GET /users/me/unread`, que se calcula al
// leer sobre lo guardado.
//
// El CA2 (rol) no está acá: necesita el `roleIds` de community, que llega con
// su propio PR.
func TestIntegration_MentionReachesTheMentionedUserOnTheOtherInstance(t *testing.T) {
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctx, instanceA, instanceB := twoInstances(t)

	serverID, channelID := uuid.NewString(), uuid.NewString()
	author, mentioned, bystander := uuid.NewString(), uuid.NewString(), uuid.NewString()
	// Los tres entran con VIEW_CHANNEL y SEND_MESSAGES, sin MENTION_EVERYONE.
	seedCommunityState(ctx, t, instanceA.busClient, instanceA.projection, serverID, channelID, author, mentioned)
	joinMember(ctx, t, instanceA, serverID, bystander, domain.PermissionViewChannel|domain.PermissionSendMessages)

	authorSession := instanceA.connectAs(t, author)
	mentionedSession := instanceB.connectAs(t, mentioned)
	bystanderSession := instanceB.connectAs(t, bystander)
	require.Eventually(t, func() bool {
		return instanceA.hub.HasUser(author) && instanceB.hub.HasUser(mentioned) && instanceB.hub.HasUser(bystander)
	}, 5*time.Second, 20*time.Millisecond)

	send := func(content string) string {
		t.Helper()
		require.NoError(t, authorSession.WriteJSON(map[string]any{
			"type": realtime.FrameTypeMessageSend, "channelId": channelID,
			"content": content, "clientMessageId": uuid.NewString(),
		}))
		ack := readUntil(t, authorSession, realtime.FrameTypeMessageAck)
		id, _ := ack["messageId"].(string)
		require.NotEmpty(t, id)
		return id
	}

	// --- CA1: la mención a un usuario ---
	first := send("hola <@" + mentioned + "> mirá esto")

	seen := framesUntilCreated(t, mentionedSession, first)
	assert.Equal(t, []string{realtime.FrameTypeMessageCreated}, typesOf(seen), "the mention comes after the message")
	mention := readUntil(t, mentionedSession, realtime.FrameTypeMention)
	assert.Equal(t, first, mention["messageId"])
	assert.Equal(t, author, mention["authorId"])
	assert.Equal(t, channelID, mention["channelId"])
	assert.Equal(t, serverID, mention["serverId"])

	created := lastOf(seen)
	assert.Equal(t, map[string]any{"userIds": []any{mentioned}, "roleIds": []any{}, "everyone": false}, created["mentions"],
		"the message carries what was resolved, so every client highlights it")

	// El otro miembro recibe el mensaje, pero ningún mention: el aviso es de
	// quien fue nombrado.
	assert.NotContains(t, typesOf(framesUntilCreated(t, bystanderSession, first)), realtime.FrameTypeMention)
	expectNoMentionAfter(t, authorSession, bystanderSession, send, "fin CA1")
	assert.Equal(t, 1, unreadMentions(t, instanceB, channelID, mentioned), "the mentioned user has one unread mention")
	assert.Zero(t, unreadMentions(t, instanceB, channelID, bystander), "and the other member none")

	// --- CA4: @everyone sin el permiso queda como texto ---
	denied := send("@everyone sin permiso")
	deniedCreated := lastOf(framesUntilCreated(t, bystanderSession, denied))
	assert.Equal(t, "@everyone sin permiso", deniedCreated["content"], "the text stays as the author wrote it")
	assert.Equal(t, false, deniedCreated["mentions"].(map[string]any)["everyone"])
	_ = framesUntilCreated(t, mentionedSession, denied)
	expectNoMentionAfter(t, authorSession, bystanderSession, send, "fin CA4")

	// --- CA3: con MENTION_EVERYONE avisa a todos ---
	grantMentionEveryone(ctx, t, instanceA, serverID, author)
	granted := send("@everyone ahora sí")
	grantedCreated := lastOf(framesUntilCreated(t, bystanderSession, granted))
	assert.Equal(t, true, grantedCreated["mentions"].(map[string]any)["everyone"])
	assert.Equal(t, granted, readUntil(t, bystanderSession, realtime.FrameTypeMention)["messageId"], "the one who was not named is told by @everyone")
	_ = framesUntilCreated(t, mentionedSession, granted)
	assert.Equal(t, granted, readUntil(t, mentionedSession, realtime.FrameTypeMention)["messageId"])
	assert.Equal(t, 2, unreadMentions(t, instanceB, channelID, mentioned), "the direct mention and the @everyone: the one without permission does not count")
	assert.Equal(t, 1, unreadMentions(t, instanceB, channelID, bystander), "only the @everyone")
	assert.Zero(t, unreadMentions(t, instanceA, channelID, author), "the author's own messages never count")

	// --- Historial: las menciones quedan guardadas ---
	history := getHistory(t, instanceB, channelID, mentioned)
	byID := map[string]map[string]any{}
	for _, m := range history {
		byID[m["messageId"].(string)] = m["mentions"].(map[string]any)
	}
	assert.Equal(t, []any{mentioned}, byID[first]["userIds"])
	assert.Equal(t, true, byID[granted]["everyone"])
	assert.Equal(t, false, byID[denied]["everyone"])

	// --- Editar recalcula, pero no avisa ---
	status := patchMessage(ctx, t, instanceB, channelID, first, author, "ahora solo <@"+bystander+">")
	assert.Equal(t, http.StatusOK, status)
	updated := readUntil(t, bystanderSession, realtime.FrameTypeMessageUpdated)
	assert.Equal(t, map[string]any{"userIds": []any{bystander}, "roleIds": []any{}, "everyone": false}, updated["mentions"])
	last := expectNoMentionAfter(t, authorSession, bystanderSession, send, "fin edición")
	assert.Equal(t, 1, unreadMentions(t, instanceB, channelID, mentioned), "the edit took the mention away from the mentioned user")
	assert.Equal(t, 2, unreadMentions(t, instanceB, channelID, bystander), "and gave it to the other one, who was not notified live")

	// Marcar el canal como leído deja el contador en cero.
	require.Equal(t, http.StatusOK, markRead(t, instanceB, channelID, mentioned, last))
	assert.Zero(t, unreadMentions(t, instanceB, channelID, mentioned))
}

// twoInstances levanta un Mongo y un RabbitMQ reales y dos instancias de chat
// contra ellos, con las menciones cableadas igual que en main.go.
func twoInstances(t *testing.T) (context.Context, *serviceInstance, *serviceInstance) {
	t.Helper()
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
	return ctx, newServiceInstance(ctx, t, cfg), newServiceInstance(ctx, t, cfg)
}

// setRoles publica un permissions-changed de userID con sus roles, como lo
// manda community, y espera a que la proyección los tenga.
func setRoles(ctx context.Context, t *testing.T, instance *serviceInstance, serverID, userID string, permissions int64, roles []string) {
	t.Helper()
	event, err := pubsub.NewEnvelope(bus.EventPermissionsChanged, "community", bus.PermissionsChanged{
		ServerID: serverID,
		Members:  []bus.MemberPermissions{{UserID: userID, Permissions: permissions, RoleIDs: &roles}},
	})
	require.NoError(t, err)
	require.NoError(t, instance.busClient.Publish(ctx, event))
	require.Eventually(t, func() bool {
		contexts, err := instance.projection.MentionContext(ctx, userID)
		if err != nil {
			return false
		}
		got, ok := contexts[serverID]
		return ok && len(got.RoleIDs) == len(roles)
	}, 5*time.Second, 50*time.Millisecond, "the projection did not apply the roles in time")
}

// joinMember suma a userID al servidor con esos permisos y espera a que la
// proyección lo vea.
func joinMember(ctx context.Context, t *testing.T, instance *serviceInstance, serverID, userID string, permissions int64) {
	t.Helper()
	publish := func(eventType string, data any) {
		event, err := pubsub.NewEnvelope(eventType, "community", data)
		require.NoError(t, err)
		require.NoError(t, instance.busClient.Publish(ctx, event))
	}
	publish(bus.EventMemberJoined, bus.MemberChanged{ServerID: serverID, UserID: userID})
	publish(bus.EventPermissionsChanged, bus.PermissionsChanged{
		ServerID: serverID,
		Members:  []bus.MemberPermissions{{UserID: userID, Permissions: permissions}},
	})
	require.Eventually(t, func() bool {
		ok, err := instance.projection.CanViewServer(ctx, serverID, userID)
		return err == nil && ok
	}, 5*time.Second, 50*time.Millisecond, "the projection did not see the new member in time")
}

func grantMentionEveryone(ctx context.Context, t *testing.T, instance *serviceInstance, serverID, userID string) {
	t.Helper()
	event, err := pubsub.NewEnvelope(bus.EventPermissionsChanged, "community", bus.PermissionsChanged{
		ServerID: serverID,
		Members: []bus.MemberPermissions{{
			UserID:      userID,
			Permissions: domain.PermissionViewChannel | domain.PermissionSendMessages | domain.PermissionMentionEveryone,
		}},
	})
	require.NoError(t, err)
	require.NoError(t, instance.busClient.Publish(ctx, event))
	require.Eventually(t, func() bool {
		perms, err := instance.projection.MemberPermissions(ctx, serverID, userID)
		return err == nil && domain.HasPermission(perms, domain.PermissionMentionEveryone)
	}, 5*time.Second, 50*time.Millisecond, "the projection did not apply the new permissions in time")
}

// readUntil lee frames hasta el primero de ese tipo y lo devuelve, salteando
// los demás (los avisos `invalidate` de dar permisos, por ejemplo).
func readUntil(t *testing.T, conn *websocket.Conn, frameType string) map[string]any {
	t.Helper()
	for {
		frame := readFrame(t, conn)
		if frame["type"] == frameType {
			return frame
		}
	}
}

// framesUntilCreated lee frames hasta el message.created de messageID y
// devuelve los que vio antes y él, sin los `invalidate`, que no son del caso.
func framesUntilCreated(t *testing.T, conn *websocket.Conn, messageID string) []map[string]any {
	t.Helper()
	var seen []map[string]any
	for {
		frame := readFrame(t, conn)
		if frame["type"] == realtime.FrameTypeInvalidate {
			continue
		}
		seen = append(seen, frame)
		if frame["type"] == realtime.FrameTypeMessageCreated && frame["messageId"] == messageID {
			return seen
		}
	}
}

func typesOf(frames []map[string]any) []string {
	types := make([]string, len(frames))
	for i, f := range frames {
		types[i], _ = f["type"].(string)
	}
	return types
}

func lastOf(frames []map[string]any) map[string]any { return frames[len(frames)-1] }

// expectNoMentionAfter manda un mensaje de cierre y verifica que, hasta que le
// llega a observer, no pasó ningún `mention`. Como el aviso sale pegado a su
// mensaje y el cierre va después, un mention perdido tendría que aparecer antes.
func expectNoMentionAfter(t *testing.T, _ *websocket.Conn, observer *websocket.Conn, send func(string) string, content string) string {
	t.Helper()
	id := send(content)
	for _, f := range framesUntilCreated(t, observer, id) {
		assert.NotEqual(t, realtime.FrameTypeMention, f["type"], "nobody should have been notified")
	}
	return id
}

// unreadMentions es el mentionCount que `GET /users/me/unread` le da a userID
// para channelID.
func unreadMentions(t *testing.T, instance *serviceInstance, channelID, userID string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, instance.httpURL+"/users/me/unread", nil)
	require.NoError(t, err)
	req.Header.Set("X-User-Id", userID)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var body struct {
		Data []struct {
			ChannelID         string `json:"channelId"`
			MentionCount      int    `json:"mentionCount"`
			NotificationLevel string `json:"notificationLevel"`
		} `json:"data"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	for _, item := range body.Data {
		if item.ChannelID == channelID {
			assert.Equal(t, "mentions", item.NotificationLevel)
			return item.MentionCount
		}
	}
	t.Fatalf("channel %s is not in the unread list of %s", channelID, userID)
	return 0
}

func markRead(t *testing.T, instance *serviceInstance, channelID, userID, messageID string) int {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"messageId": messageID})
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPut,
		instance.httpURL+"/channels/"+channelID+"/read", bytes.NewReader(payload))
	require.NoError(t, err)
	req.Header.Set("X-User-Id", userID)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	return resp.StatusCode
}

func getHistory(t *testing.T, instance *serviceInstance, channelID, userID string) []map[string]any {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet,
		instance.httpURL+"/api/v1/channels/"+channelID+"/messages", nil)
	require.NoError(t, err)
	req.Header.Set("X-User-Id", userID)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var body struct {
		Data []map[string]any `json:"data"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	return body.Data
}

func patchMessage(ctx context.Context, t *testing.T, instance *serviceInstance, channelID, messageID, userID, content string) int {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"content": content})
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch,
		instance.httpURL+"/channels/"+channelID+"/messages/"+messageID, bytes.NewReader(payload))
	require.NoError(t, err)
	req.Header.Set("X-User-Id", userID)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	return resp.StatusCode
}

// TestIntegration_RoleMentionReachesItsMembersOnTheOtherInstance prueba el CA2
// de SCRUM-47 de punta a punta: community publica los roles de cada miembro
// (`roleIds`), el autor menciona un rol en A y quienes lo tienen, mirando
// desde B, reciben el aviso. Quien no lo tiene, no. Y perder el rol corta el
// aviso y el contador.
func TestIntegration_RoleMentionReachesItsMembersOnTheOtherInstance(t *testing.T) {
	ctx, instanceA, instanceB := twoInstances(t)

	serverID, channelID, mods := uuid.NewString(), uuid.NewString(), uuid.NewString()
	author, holder, plain := uuid.NewString(), uuid.NewString(), uuid.NewString()
	member := domain.PermissionViewChannel | domain.PermissionSendMessages
	seedCommunityState(ctx, t, instanceA.busClient, instanceA.projection, serverID, channelID, author, holder)
	joinMember(ctx, t, instanceA, serverID, plain, member)
	setRoles(ctx, t, instanceA, serverID, holder, member, []string{mods})
	setRoles(ctx, t, instanceA, serverID, plain, member, []string{})

	authorSession := instanceA.connectAs(t, author)
	holderSession := instanceB.connectAs(t, holder)
	plainSession := instanceB.connectAs(t, plain)
	require.Eventually(t, func() bool {
		return instanceA.hub.HasUser(author) && instanceB.hub.HasUser(holder) && instanceB.hub.HasUser(plain)
	}, 5*time.Second, 20*time.Millisecond)

	send := func(content string) string {
		t.Helper()
		require.NoError(t, authorSession.WriteJSON(map[string]any{
			"type": realtime.FrameTypeMessageSend, "channelId": channelID,
			"content": content, "clientMessageId": uuid.NewString(),
		}))
		id, _ := readUntil(t, authorSession, realtime.FrameTypeMessageAck)["messageId"].(string)
		require.NotEmpty(t, id)
		return id
	}
	roleMark := "<@&" + mods + ">"

	// Sin MENTION_EVERYONE el rol queda como texto: nadie recibe nada.
	text := send("reunión " + roleMark)
	created := lastOf(framesUntilCreated(t, plainSession, text))
	assert.Equal(t, []any{}, created["mentions"].(map[string]any)["roleIds"], "the role stays as text without the permission (CA4)")
	assert.Equal(t, 0, unreadMentions(t, instanceB, channelID, holder))
	expectNoMentionAfter(t, authorSession, plainSession, send, "fin sin permiso")

	// Con el permiso, el aviso llega a quien tiene el rol (CA2).
	grantMentionEveryone(ctx, t, instanceA, serverID, author)
	first := send("equipo " + roleMark)
	_ = framesUntilCreated(t, plainSession, first)
	createdForHolder := lastOf(framesUntilCreated(t, holderSession, first))
	assert.Equal(t, []any{mods}, createdForHolder["mentions"].(map[string]any)["roleIds"])
	mention := readUntil(t, holderSession, realtime.FrameTypeMention)
	assert.Equal(t, first, mention["messageId"], "everyone with the role is notified, and after the message")
	assert.Equal(t, 1, unreadMentions(t, instanceB, channelID, holder), "the mention without permission does not count, this one does")
	assert.Zero(t, unreadMentions(t, instanceB, channelID, plain), "whoever lacks the role is not mentioned")
	expectNoMentionAfter(t, authorSession, plainSession, send, "fin con permiso")

	// Perder el rol corta el aviso y el contador, que se calcula al leer.
	setRoles(ctx, t, instanceA, serverID, holder, member, []string{})
	_ = send("otra vez " + roleMark)
	// Lee todo lo que le llegó a quien perdió el rol hasta el mensaje de cierre y
	// verifica que ninguno fue un `mention`.
	expectNoMentionAfter(t, authorSession, holderSession, send, "fin sin rol")
	assert.Zero(t, unreadMentions(t, instanceB, channelID, holder), "and the earlier mention stops counting: the roles are the ones held on read")
}
