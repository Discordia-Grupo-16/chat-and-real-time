package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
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

// TestIntegration_ReactionReachesTheOtherInstance prueba SCRUM-49 de punta a
// punta con dos instancias reales: sin ADD_REACTIONS no se puede (CA3); una
// reacción hecha en B le llega en vivo al que mira desde A (CA1); un reintento
// no vuelve a avisar; volver a elegir el emoji lo retira (CA2), y el historial
// trae cómo quedó.
func TestIntegration_ReactionReachesTheOtherInstance(t *testing.T) {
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
	reactor := uuid.NewString()
	// Los dos entran con VIEW_CHANNEL y SEND_MESSAGES, sin ADD_REACTIONS.
	seedCommunityState(ctx, t, instanceA.busClient, instanceA.projection, serverID, channelID, author, reactor)

	msg, _, err := instanceA.messages.Create(ctx, domain.NewMessage(domain.Message{
		ChannelID: channelID, ServerID: serverID, AuthorID: author, Content: "¿pizza?", ClientMessageID: uuid.NewString(),
	}, time.Now()))
	require.NoError(t, err)

	authorSession := instanceA.connectAs(t, author)
	reactorSession := instanceB.connectAs(t, reactor)
	require.Eventually(t, func() bool {
		return instanceA.hub.HasUser(author) && instanceB.hub.HasUser(reactor)
	}, 5*time.Second, 20*time.Millisecond)

	const thumbsUp = "👍🏽"
	react := func(instance *serviceInstance, method, userID string) int {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method,
			instance.httpURL+"/channels/"+channelID+"/messages/"+msg.ID+"/reactions/"+url.PathEscape(thumbsUp), nil)
		require.NoError(t, err)
		req.Header.Set("X-User-Id", userID)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	// Dar permisos manda avisos `invalidate` (ADR-0017) por otra cola: se saltean
	// acá, que solo mira los frames de reacciones.
	nextReactions := func(session *websocket.Conn) map[string]any {
		t.Helper()
		for {
			frame := readFrame(t, session)
			if frame["type"] != realtime.FrameTypeInvalidate {
				return frame
			}
		}
	}
	expectReactions := func(version float64, users ...string) {
		t.Helper()
		userIDs := make([]any, len(users))
		for i, u := range users {
			userIDs[i] = u
		}
		want := []any{}
		if len(users) > 0 {
			want = []any{map[string]any{"emoji": thumbsUp, "userIds": userIDs}}
		}
		for name, session := range map[string]*websocket.Conn{"autor en la instancia A": authorSession, "quien reacciona en la B": reactorSession} {
			frame := nextReactions(session)
			assert.Equal(t, realtime.FrameTypeMessageReactions, frame["type"], name)
			assert.Equal(t, msg.ID, frame["messageId"], name)
			assert.Equal(t, version, frame["reactionsVersion"], name+": the next frame must be this change, not a retried one")
			assert.Equal(t, want, frame["reactions"], name)
		}
	}

	// CA3: sin ADD_REACTIONS no se puede.
	require.Equal(t, http.StatusForbidden, react(instanceB, http.MethodPut, reactor))

	// community les da ADD_REACTIONS a los dos, como hace la migración del rol
	// por defecto (SCRUM-178).
	event, err := pubsub.NewEnvelope(bus.EventPermissionsChanged, "community", bus.PermissionsChanged{
		ServerID: serverID,
		Members: []bus.MemberPermissions{
			{UserID: author, Permissions: domain.PermissionViewChannel | domain.PermissionSendMessages | domain.PermissionAddReactions},
			{UserID: reactor, Permissions: domain.PermissionViewChannel | domain.PermissionSendMessages | domain.PermissionAddReactions},
		},
	})
	require.NoError(t, err)
	require.NoError(t, instanceA.busClient.Publish(ctx, event))
	require.Eventually(t, func() bool {
		for _, user := range []string{author, reactor} {
			member, err := instanceB.projection.MemberAccess(ctx, serverID, user)
			if err != nil || !domain.HasPermission(member.Permissions, domain.PermissionAddReactions) {
				return false
			}
		}
		return true
	}, 5*time.Second, 50*time.Millisecond, "the projection did not apply ADD_REACTIONS in time")

	// CA1: reacciona en B y el autor lo ve en vivo en A.
	require.Equal(t, http.StatusOK, react(instanceB, http.MethodPut, reactor))
	expectReactions(1, reactor)
	// Un reintento no vuelve a avisar: el próximo frame tiene que ser el del autor.
	require.Equal(t, http.StatusOK, react(instanceB, http.MethodPut, reactor))

	require.Equal(t, http.StatusOK, react(instanceA, http.MethodPut, author))
	expectReactions(2, reactor, author)

	// CA2: volver a elegir el mismo emoji retira la reacción propia.
	require.Equal(t, http.StatusOK, react(instanceB, http.MethodDelete, reactor))
	expectReactions(3, author)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, instanceB.httpURL+"/api/v1/channels/"+channelID+"/messages", nil)
	require.NoError(t, err)
	req.Header.Set("X-User-Id", reactor)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var page struct {
		Data []map[string]any `json:"data"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&page))
	require.Len(t, page.Data, 1)
	assert.Equal(t, []any{map[string]any{"emoji": thumbsUp, "userIds": []any{author}}}, page.Data[0]["reactions"],
		"a client that missed the frames gets the reactions from the history")
	assert.Equal(t, float64(3), page.Data[0]["reactionsVersion"])
}
