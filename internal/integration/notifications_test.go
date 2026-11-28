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

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

const settingsPath = "/users/me/notification-settings"

// settingRequest manda un PUT o un DELETE de preferencias como userID y devuelve
// el status.
func settingRequest(t *testing.T, instance *serviceInstance, method, path, userID, body string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, instance.httpURL+path, bytes.NewReader([]byte(body)))
	require.NoError(t, err)
	req.Header.Set("X-User-Id", userID)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	return resp.StatusCode
}

// unreadItem es lo que el GET de no leídos dice de un canal.
type unreadItem struct {
	Level    string
	Unread   bool
	Mentions int
}

func unreadItems(t *testing.T, instance *serviceInstance, userID string) map[string]unreadItem {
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
			Unread            bool   `json:"unread"`
			MentionCount      int    `json:"mentionCount"`
			NotificationLevel string `json:"notificationLevel"`
		} `json:"data"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	out := map[string]unreadItem{}
	for _, it := range body.Data {
		out[it.ChannelID] = unreadItem{it.NotificationLevel, it.Unread, it.MentionCount}
	}
	return out
}

// settingFrame espera el próximo notification-settings.updated y devuelve su
// ajuste.
func settingFrame(t *testing.T, conn *websocket.Conn) map[string]any {
	t.Helper()
	frame := readUntil(t, conn, realtime.FrameTypeNotificationSettingsUpdated)
	setting, ok := frame["setting"].(map[string]any)
	require.True(t, ok, "the frame must carry the setting: %v", frame)
	return setting
}

// TestIntegration_NotificationSettings prueba SCRUM-77 y SCRUM-78 de punta a
// punta con dos instancias reales. Los pedidos entran por una instancia y el
// usuario está conectado a la otra.
//
//   - CA1 y CA2 de 78: el ajuste reemplaza el defecto, y gana el del canal.
//   - CA1 y CA2 de 77: silenciar deja el canal no leído y con sus menciones
//     reales, pero con nivel `none`; el servidor silenciado apaga todos sus canales.
//   - CA3 de 77: reactivar devuelve el nivel que había elegido.
//   - El relevo llega a la otra instancia, y un PUT repetido no publica.
//   - Los ajustes se borran al dejar el servidor y al borrarse un canal.
func TestIntegration_NotificationSettings(t *testing.T) {
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctx, instanceA, instanceB := twoInstances(t)

	serverID, general, random := uuid.NewString(), uuid.NewString(), uuid.NewString()
	author, member := uuid.NewString(), uuid.NewString()
	seedCommunityState(ctx, t, instanceA.busClient, instanceA.projection, serverID, general, author, member)
	publish := func(eventType string, data any) {
		t.Helper()
		event, err := pubsub.NewEnvelope(eventType, "community", data)
		require.NoError(t, err)
		require.NoError(t, instanceA.busClient.Publish(ctx, event))
	}
	publish(bus.EventChannelCreated, bus.ChannelCreated{ChannelID: random, ServerID: serverID, Name: "random", Type: "text"})
	require.Eventually(t, func() bool {
		_, err := instanceA.projection.Channel(ctx, random)
		return err == nil
	}, 5*time.Second, 50*time.Millisecond)

	authorSession := instanceA.connectAs(t, author)
	memberSession := instanceB.connectAs(t, member)
	require.Eventually(t, func() bool {
		return instanceA.hub.HasUser(author) && instanceB.hub.HasUser(member)
	}, 5*time.Second, 20*time.Millisecond)

	send := func(channelID, content string) {
		t.Helper()
		require.NoError(t, authorSession.WriteJSON(map[string]any{
			"type": realtime.FrameTypeMessageSend, "channelId": channelID,
			"content": content, "clientMessageId": uuid.NewString(),
		}))
		readUntil(t, authorSession, realtime.FrameTypeMessageAck)
	}
	// Los dos canales con algo sin leer, y uno con una mención al usuario.
	send(general, "hola <@"+member+">")
	send(random, "hola a todos")

	assertLevels := func(msg, generalWant, randomWant string) {
		t.Helper()
		got := unreadItems(t, instanceB, member)
		assert.Equal(t, generalWant, got[general].Level, "#general: "+msg)
		assert.Equal(t, randomWant, got[random].Level, "#random: "+msg)
	}
	put := func(path, body string) int {
		t.Helper()
		// Siempre contra la instancia A: el frame tiene que cruzar a la B.
		return settingRequest(t, instanceA, http.MethodPut, path, member, body)
	}
	channelPath, serverPath := settingsPath+"/channels/"+general, settingsPath+"/servers/"+serverID

	assertLevels("without preferences it is the default", "mentions", "mentions")

	// --- CA1 de 78: el ajuste de un canal reemplaza el defecto, y llega a la otra instancia ---
	require.Equal(t, http.StatusOK, put(channelPath, `{"level":"all","muted":false}`))
	got := settingFrame(t, memberSession)
	assert.Equal(t, "channel", got["scopeType"])
	assert.Equal(t, general, got["scopeId"])
	assert.Equal(t, serverID, got["serverId"])
	assert.Equal(t, "all", got["level"], "the session on the other instance learns the new setting")
	assertLevels("only the saved channel changes", "all", "mentions")

	// --- Un PUT repetido no publica: el próximo frame es el del cambio siguiente ---
	require.Equal(t, http.StatusOK, put(channelPath, `{"level":"all","muted":false}`))
	require.Equal(t, http.StatusOK, put(serverPath, `{"level":"none","muted":false}`))
	got = settingFrame(t, memberSession)
	assert.Equal(t, "server", got["scopeType"], "the repeated PUT published nothing: the next frame is the server's")
	assert.Equal(t, "none", got["level"])

	// --- CA2 de 78: gana el canal sobre el servidor ---
	assertLevels("the channel wins over the server", "all", "none")

	// --- CA1 y CA2 de 77: silenciar el servidor apaga todos sus canales, también el que tiene nivel propio ---
	require.Equal(t, http.StatusOK, put(serverPath, `{"level":"all","muted":true}`))
	settingFrame(t, memberSession)
	assertLevels("a muted server silences every channel", "none", "none")
	muted := unreadItems(t, instanceB, member)
	assert.True(t, muted[general].Unread && muted[random].Unread, "muting must not mark anything as read")
	assert.Equal(t, 1, muted[general].Mentions, "nor hide the real mention")

	// --- CA3 de 77: reactivar devuelve el nivel que había elegido ---
	require.Equal(t, http.StatusOK, put(serverPath, `{"level":"all","muted":false}`))
	settingFrame(t, memberSession)
	assertLevels("unmuting gives the chosen level back", "all", "all")

	// --- DELETE: vuelve al defecto, y las otras sesiones lo ven como level null ---
	require.Equal(t, http.StatusNoContent, settingRequest(t, instanceA, http.MethodDelete, channelPath, member, ""))
	got = settingFrame(t, memberSession)
	assert.Nil(t, got["level"], "a DELETE reaches the other sessions as level null")
	assert.Equal(t, false, got["muted"])
	require.Equal(t, http.StatusNoContent, settingRequest(t, instanceA, http.MethodDelete, serverPath, member, ""))
	settingFrame(t, memberSession)
	assertLevels("after the deletes everything is the default again", "mentions", "mentions")

	// --- Borrar un canal borra los ajustes que tenía, de todos ---
	require.Equal(t, http.StatusOK, settingRequest(t, instanceA, http.MethodPut, settingsPath+"/channels/"+random, author, `{"level":"none","muted":true}`))
	require.Equal(t, http.StatusOK, settingRequest(t, instanceA, http.MethodPut, settingsPath+"/servers/"+serverID, author, `{"level":"all","muted":false}`))
	publish(bus.EventChannelDeleted, bus.ChannelDeleted{ChannelID: random})
	require.Eventually(t, func() bool {
		saved, err := instanceB.notifications.ListByUser(ctx, author)
		return err == nil && len(saved) == 1 && saved[0].ScopeType == domain.ScopeServer
	}, 5*time.Second, 50*time.Millisecond, "the deleted channel's setting must be gone and the server's must stay")

	// --- Dejar el servidor borra los ajustes del usuario en él ---
	require.Equal(t, http.StatusOK, put(channelPath, `{"level":"none","muted":true}`))
	require.Equal(t, http.StatusOK, put(serverPath, `{"level":"all","muted":false}`))
	saved, err := instanceB.notifications.ListByUser(ctx, member)
	require.NoError(t, err)
	require.Len(t, saved, 2)
	publish(bus.EventMemberLeft, bus.MemberChanged{ServerID: serverID, UserID: member})
	require.Eventually(t, func() bool {
		saved, err := instanceB.notifications.ListByUser(ctx, member)
		return err == nil && len(saved) == 0
	}, 5*time.Second, 50*time.Millisecond, "leaving the server must delete the member's settings in it")
	left, err := instanceB.notifications.ListByUser(ctx, author)
	require.NoError(t, err)
	assert.Len(t, left, 1, "another member's settings must stay")

	// --- Si vuelve, arranca de cero ---
	joinMember(ctx, t, instanceA, serverID, member, domain.PermissionViewChannel|domain.PermissionSendMessages)
	saved, err = instanceB.notifications.ListByUser(ctx, member)
	require.NoError(t, err)
	assert.Empty(t, saved, "whoever comes back starts with the defaults")
	// #random ya no existe (se borró arriba): solo queda #general.
	assert.Equal(t, "mentions", unreadItems(t, instanceB, member)[general].Level, "back in the server, the defaults")
}
