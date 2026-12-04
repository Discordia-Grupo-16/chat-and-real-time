package bus_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

const (
	uiOwnerID  = "0f0f0f0f-0000-4000-8000-00000000000a"
	uiMemberID = "0f0f0f0f-0000-4000-8000-00000000000b"
)

// notice es un aviso tal como lo recibió el hub, ya decodificado: a quién iba
// (un servidor o un usuario) y el frame.
type notice struct {
	serverID string
	userID   string
	all      bool
	frame    realtime.InvalidateFrame
	// viaMessages marca un aviso de servidor que salió por la suscripción de
	// mensajes (Broadcast) y no por la de avisos (ADR-0019).
	viaMessages bool
}

// uiRecorder es un bus.UIHub que anota los avisos que le entregan.
type uiRecorder struct {
	mu      sync.Mutex
	notices []notice
}

func (r *uiRecorder) Broadcast(serverID string, payload []byte) {
	r.record(notice{serverID: serverID, viaMessages: true}, payload)
}

func (r *uiRecorder) BroadcastNotice(serverID string, payload []byte) {
	r.record(notice{serverID: serverID}, payload)
}

func (r *uiRecorder) SendToUser(userID string, payload []byte) {
	r.record(notice{userID: userID}, payload)
}

func (r *uiRecorder) BroadcastAll(payload []byte) {
	r.record(notice{all: true}, payload)
}

func (r *uiRecorder) record(n notice, payload []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	// Lo que sale por el socket es JSON: se decodifica para comprobar el
	// contrato y no la estructura interna.
	if err := json.Unmarshal(payload, &n.frame); err != nil {
		panic(err)
	}
	r.notices = append(r.notices, n)
}

func (r *uiRecorder) snapshot() []notice {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]notice(nil), r.notices...)
}

// serversStub es un bus.UserServersReader con una respuesta fija.
// servers son los servidores donde el usuario es miembro activo. Los que
// además puede ver (ActiveServers) se responden aparte: el aviso de perfil no
// tiene que depender de ellos (ADR-0019).
type serversStub struct {
	servers       []string
	visible       []string
	members       []string
	err           error
	asked         []string
	askedForUsers []string
	moderators    []string
	auditViewers  []string
}

// MembersWithPermission devuelve moderators para MODERATE_MEMBERS y
// auditViewers para VIEW_AUDIT_LOG, así cada test fija quién tiene qué bit.
func (s *serversStub) MembersWithPermission(_ context.Context, _ string, permission int64) ([]string, error) {
	switch permission {
	case domain.PermissionModerateMembers:
		return s.moderators, s.err
	case domain.PermissionViewAuditLog:
		return s.auditViewers, s.err
	default:
		return nil, s.err
	}
}

func (s *serversStub) MemberServers(_ context.Context, userID string) ([]string, error) {
	s.asked = append(s.asked, userID)
	return s.servers, s.err
}

func (s *serversStub) ServerMembers(_ context.Context, serverID string) ([]string, error) {
	s.askedForUsers = append(s.askedForUsers, serverID)
	return s.members, s.err
}
func (s *serversStub) ActiveServers(_ context.Context, userID string) ([]string, error) {
	s.asked = append(s.asked, userID)
	return s.visible, s.err
}

func uiEvent(t *testing.T, eventType string, data any) pubsub.Envelope {
	t.Helper()
	event, err := pubsub.NewEnvelope(eventType, "community", data)
	require.NoError(t, err)
	return event
}

// publishUI suscribe el consumer de avisos a un bus en memoria, publica el
// evento y devuelve los avisos que salieron.
func publishUI(t *testing.T, servers bus.UserServersReader, event pubsub.Envelope) (*uiRecorder, *pubsubtest.Bus) {
	t.Helper()
	memBus := pubsubtest.New()
	rec := &uiRecorder{}
	require.NoError(t, bus.SubscribeUIEvents(context.Background(), memBus, rec, servers, discardLogger))

	require.NoError(t, memBus.Publish(context.Background(), event))
	return rec, memBus
}

func serverNotice(server string, resources ...string) notice {
	return notice{serverID: server, frame: realtime.InvalidateFrame{
		Type: "invalidate", ServerID: server, Resources: resources,
	}}
}

func userNotice(user, server string, resources ...string) notice {
	return notice{userID: user, frame: realtime.InvalidateFrame{
		Type: "invalidate", ServerID: server, Resources: resources,
	}}
}

func TestUIEvents_ChannelChanges_NoticeTheServerToRefetchChannels(t *testing.T) {
	for _, eventType := range []string{bus.EventChannelCreated, bus.EventChannelUpdated, bus.EventChannelDeleted} {
		t.Run(eventType, func(t *testing.T) {
			rec, memBus := publishUI(t, &serversStub{}, uiEvent(t, eventType,
				map[string]string{"channelId": channelID, "serverId": serverID}))

			assert.Equal(t, []notice{serverNotice(serverID, "channels")}, rec.snapshot())
			assert.Empty(t, memBus.DeadLettered())
		})
	}
}

func TestUIEvents_MemberJoined_NoticesTheServerAndTheUser(t *testing.T) {
	rec, _ := publishUI(t, &serversStub{}, uiEvent(t, bus.EventMemberJoined,
		bus.MemberChanged{ServerID: serverID, UserID: userID}))

	assert.Equal(t, []notice{
		serverNotice(serverID, "members"),
		userNotice(userID, "", "servers"),
	}, rec.snapshot())
}

func TestUIEvents_MemberLeft_AddsBansOnlyWhenTheyWereBanned(t *testing.T) {
	cases := map[string][]string{
		"left":      {"members"},
		"kicked":    {"members"},
		"banned":    {"members", "bans"},
		"":          {"members"},
		"inventado": {"members"}, // un reason desconocido se trata como "left"
	}
	for reason, resources := range cases {
		t.Run("reason="+reason, func(t *testing.T) {
			rec, _ := publishUI(t, &serversStub{}, uiEvent(t, bus.EventMemberLeft,
				map[string]string{"serverId": serverID, "userId": userID, "reason": reason}))

			assert.Equal(t, []notice{
				serverNotice(serverID, resources...),
				userNotice(userID, "", "servers"),
			}, rec.snapshot())
		})
	}
}

// El aviso al afectado va por su usuario y no por el servidor: el relevo lo
// desuscribe de forma asincrónica y el Broadcast puede no llegarle.
func TestUIEvents_PermissionsChanged_NoticesEachAffectedUserNotTheServer(t *testing.T) {
	rec, _ := publishUI(t, &serversStub{}, uiEvent(t, bus.EventPermissionsChanged, bus.PermissionsChanged{
		ServerID: serverID,
		Members: []bus.MemberPermissions{
			{UserID: userID, Permissions: 3},
			{UserID: uiMemberID, Permissions: 0},
		},
	}))

	assert.Equal(t, []notice{
		userNotice(userID, serverID, "permissions", "channels"),
		userNotice(uiMemberID, serverID, "permissions", "channels"),
	}, rec.snapshot())
}

// muted y unmuted producen los mismos dos avisos: members para que los
// moderadores vean el estado, y permissions para el afectado, que relee el
// servidor y recibe my_muted_until.
func TestUIEvents_MemberMuteEvents_NoticeTheServerMembersAndTheAffectedUserPermissions(t *testing.T) {
	events := map[string]pubsub.Envelope{
		bus.EventMemberMuted: uiEvent(t, bus.EventMemberMuted, bus.MemberMuted{
			ServerID: serverID, UserID: userID, MutedUntil: occurredAt.Add(time.Hour),
		}),
		bus.EventMemberUnmuted: uiEvent(t, bus.EventMemberUnmuted, bus.MemberUnmuted{
			ServerID: serverID, UserID: userID,
		}),
	}
	for name, event := range events {
		t.Run(name, func(t *testing.T) {
			rec, memBus := publishUI(t, &serversStub{}, event)

			assert.Equal(t, []notice{
				serverNotice(serverID, "members"),
				userNotice(userID, serverID, "permissions"),
			}, rec.snapshot())
			assert.Empty(t, memBus.DeadLettered())
		})
	}
}

func TestUIEvents_ServerCreated_NoticesTheOwnersOtherSessions(t *testing.T) {
	rec, _ := publishUI(t, &serversStub{}, uiEvent(t, bus.EventServerCreated,
		map[string]string{"serverId": serverID, "name": "contrato", "ownerId": uiOwnerID}))

	assert.Equal(t, []notice{userNotice(uiOwnerID, "", "servers")}, rec.snapshot())
}

func TestUIEvents_IncidentChanges_NotifyAllConnectedUsers(t *testing.T) {
	for _, eventType := range []string{bus.EventIncidentCreated, bus.EventIncidentResolved} {
		t.Run(eventType, func(t *testing.T) {
			memBus := pubsubtest.New()
			inst := newInstance(t, memBus)
			require.NoError(t, bus.SubscribeUIEvents(context.Background(), memBus, inst.hub,
				&serversStub{}, discardLogger))
			firstUser := inst.connectAs(t, uiOwnerID)
			secondUser := inst.connectAs(t, uiMemberID)

			require.NoError(t, memBus.Publish(context.Background(), uiEvent(t, eventType,
				map[string]string{"incident_id": "incident-id"})))

			want := `{"type":"invalidate","resources":["incidents"]}`
			assert.JSONEq(t, want, readText(t, firstUser))
			assert.JSONEq(t, want, readText(t, secondUser))
			assert.Empty(t, memBus.DeadLettered())
		})
	}
}

func TestUIEvents_ServerDeleted_NoticesTheServer(t *testing.T) {
	servers := &serversStub{members: []string{userID, uiMemberID}}
	rec, _ := publishUI(t, servers, uiEvent(t, bus.EventServerDeleted,
		map[string]string{"serverId": serverID}))

	assert.Equal(t, []notice{
		userNotice(userID, serverID, "server", "servers"),
		userNotice(uiMemberID, serverID, "server", "servers"),
	}, rec.snapshot())
	assert.Equal(t, []string{serverID}, servers.askedForUsers)
}

// A todos los suscriptos al servidor: tienen que ver la corona en el nuevo
// owner. Los permisos de los dos llegan aparte, con permissions-changed.
func TestUIEvents_OwnershipTransferred_NoticesTheServerToRefetchIt(t *testing.T) {
	t.Parallel()
	rec, memBus := publishUI(t, &serversStub{}, uiEvent(t, bus.EventOwnershipTransferred,
		map[string]string{"serverId": serverID, "previousOwnerId": uiOwnerID, "newOwnerId": uiMemberID}))

	assert.Equal(t, []notice{serverNotice(serverID, "server")}, rec.snapshot())
	assert.Empty(t, memBus.DeadLettered())
}

// A los dos involucrados por su usuario: el destinatario relee sus pendientes
// y el owner, la última transferencia de ese servidor.
func TestUIEvents_OwnershipTransferChanged_NoticesTheRecipientAndTheOwner(t *testing.T) {
	t.Parallel()
	rec, memBus := publishUI(t, &serversStub{}, uiEvent(t, bus.EventOwnershipTransferChanged,
		map[string]string{"serverId": serverID, "fromUserId": uiOwnerID, "toUserId": uiMemberID}))

	assert.Equal(t, []notice{
		userNotice(uiMemberID, serverID, "ownershipTransfers"),
		userNotice(uiOwnerID, serverID, "ownershipTransfers"),
	}, rec.snapshot())
	assert.Empty(t, memBus.DeadLettered())
}

func TestUIEvents_ServerSuspended_NoticesMembersWithEmptyServerID(t *testing.T) {
	servers := &serversStub{members: []string{userID, uiMemberID}}
	rec, memBus := publishUI(t, servers, uiEvent(t, bus.EventServerSuspended,
		map[string]string{"serverId": serverID}))

	assert.Equal(t, []notice{
		userNotice(userID, "", "server", "servers"),
		userNotice(uiMemberID, "", "server", "servers"),
	}, rec.snapshot())
	assert.Empty(t, memBus.DeadLettered())
}

func TestUIEvents_ServerReactivated_NoticesMembersWithSameEmptyServerIDFrame(t *testing.T) {
	servers := &serversStub{members: []string{userID, uiMemberID}}
	rec, memBus := publishUI(t, servers, uiEvent(t, bus.EventServerReactivated,
		map[string]string{"serverId": serverID}))

	assert.Equal(t, []notice{
		userNotice(userID, "", "server", "servers"),
		userNotice(uiMemberID, "", "server", "servers"),
	}, rec.snapshot())
	assert.Empty(t, memBus.DeadLettered())
}

func TestUIEvents_ProfileUpdated_NoticesTheUserAndEachOfTheirServers(t *testing.T) {
	const otherServer = "9d8c7b6a-5f4e-4d3c-8b2a-1f0e9d8c7b6a"
	servers := &serversStub{servers: []string{serverID, otherServer}}

	rec, _ := publishUI(t, servers, uiEvent(t, bus.EventProfileUpdated, map[string]string{"userId": userID}))

	members := func(server string) notice {
		n := serverNotice(server, "members")
		n.frame.UserID = userID
		return n
	}
	assert.Equal(t, []notice{
		userNotice(userID, "", "profile"),
		members(serverID),
		members(otherServer),
	}, rec.snapshot(), "el userId viaja para que el cliente descarte el perfil guardado de esa persona")
	assert.Equal(t, []string{userID}, servers.asked)
}

// El aviso de perfil llega también a los servidores donde el usuario no tiene
// VIEW_CHANNEL: sus miembros igual lo ven en la lista de miembros (ADR-0019).
func TestUIEvents_ProfileUpdated_ReachesServersWhereTheUserCannotViewChannels(t *testing.T) {
	servers := &serversStub{servers: []string{serverID}}

	rec, _ := publishUI(t, servers, uiEvent(t, bus.EventProfileUpdated, map[string]string{"userId": userID}))

	members := serverNotice(serverID, "members")
	members.frame.UserID = userID
	assert.Equal(t, []notice{userNotice(userID, "", "profile"), members}, rec.snapshot())
}

func TestUIEvents_RoleDeleted_NoticesTheServerToRefetchRolesAndMembers(t *testing.T) {
	rec, memBus := publishUI(t, &serversStub{}, uiEvent(t, bus.EventRoleDeleted,
		map[string]string{"serverId": serverID, "roleId": channelID}))

	assert.Equal(t, []notice{serverNotice(serverID, realtime.ResourceRoles, realtime.ResourceMembers)}, rec.snapshot())
	assert.Empty(t, memBus.DeadLettered())
}

func TestUIEvents_RolesReordered_NoticesTheServerToRefetchRolesAndMembers(t *testing.T) {
	rec, memBus := publishUI(t, &serversStub{}, uiEvent(t, bus.EventRolesReordered,
		map[string]string{"serverId": serverID}))

	assert.Equal(t, []notice{serverNotice(serverID, realtime.ResourceRoles, realtime.ResourceMembers)}, rec.snapshot())
	assert.Empty(t, memBus.DeadLettered())
}

func TestUIEvents_ProfileUpdated_UserWithoutServers_OnlyNoticesTheUser(t *testing.T) {
	rec, _ := publishUI(t, &serversStub{}, uiEvent(t, bus.EventProfileUpdated, map[string]string{"userId": userID}))

	assert.Equal(t, []notice{userNotice(userID, "", "profile")}, rec.snapshot())
}

func TestUIEvents_ProfileUpdated_WhenTheProjectionFails_NothingIsSentAndTheEventIsRetried(t *testing.T) {
	memBus := pubsubtest.New()
	memBus.MaxRetries = 2
	rec := &uiRecorder{}
	servers := &serversStub{err: errors.New("mongo caído")}
	require.NoError(t, bus.SubscribeUIEvents(context.Background(), memBus, rec, servers, discardLogger))

	require.NoError(t, memBus.Publish(context.Background(),
		uiEvent(t, bus.EventProfileUpdated, map[string]string{"userId": userID})))

	assert.Empty(t, rec.snapshot(), "sin la lista de servidores no se avisa a medias")
	assert.Greater(t, len(servers.asked), 1, "un error de infraestructura se reintenta")
}

func TestUIEvents_InvalidPayload_IsDroppedWithoutRetriesAndSendsNothing(t *testing.T) {
	cases := map[string]pubsub.Envelope{
		"canal sin serverId": uiEvent(t, bus.EventChannelCreated, map[string]string{"channelId": channelID}),
		"serverId no es un uuid": uiEvent(t, bus.EventChannelUpdated,
			map[string]string{"channelId": channelID, "serverId": "no-es-uuid"}),
		"miembro sin userId": uiEvent(t, bus.EventMemberJoined, map[string]string{"serverId": serverID}),
		"permisos con un userId inválido": uiEvent(t, bus.EventPermissionsChanged, bus.PermissionsChanged{
			ServerID: serverID,
			Members:  []bus.MemberPermissions{{UserID: userID}, {UserID: "no-es-uuid"}},
		}),
		"muted sin mutedUntil":                    uiEvent(t, bus.EventMemberMuted, map[string]string{"serverId": serverID, "userId": userID}),
		"muted con userId inválido":               uiEvent(t, bus.EventMemberMuted, bus.MemberMuted{ServerID: serverID, UserID: "no-es-uuid", MutedUntil: occurredAt}),
		"unmuted sin serverId":                    uiEvent(t, bus.EventMemberUnmuted, map[string]string{"userId": userID}),
		"servidor sin ownerId":                    uiEvent(t, bus.EventServerCreated, map[string]string{"serverId": serverID}),
		"server.deleted sin serverId":             uiEvent(t, bus.EventServerDeleted, map[string]string{}),
		"server.deleted con serverId no uuid":     uiEvent(t, bus.EventServerDeleted, map[string]string{"serverId": "no-es-uuid"}),
		"server.suspended sin serverId":           uiEvent(t, bus.EventServerSuspended, map[string]string{}),
		"server.suspended con serverId no uuid":   uiEvent(t, bus.EventServerSuspended, map[string]string{"serverId": "no-es-uuid"}),
		"server.reactivated sin serverId":         uiEvent(t, bus.EventServerReactivated, map[string]string{}),
		"server.reactivated con serverId no uuid": uiEvent(t, bus.EventServerReactivated, map[string]string{"serverId": "no-es-uuid"}),
		"perfil sin userId":                       uiEvent(t, bus.EventProfileUpdated, map[string]string{}),
		"transferencia aceptada sin serverId": uiEvent(t, bus.EventOwnershipTransferred,
			map[string]string{"previousOwnerId": uiOwnerID, "newOwnerId": uiMemberID}),
		"transferencia cambiada sin serverId": uiEvent(t, bus.EventOwnershipTransferChanged,
			map[string]string{"fromUserId": uiOwnerID, "toUserId": uiMemberID}),
		"transferencia cambiada con un toUserId inválido": uiEvent(t, bus.EventOwnershipTransferChanged,
			map[string]string{"serverId": serverID, "fromUserId": uiOwnerID, "toUserId": "no-es-uuid"}),
		"transferencia cambiada con un fromUserId inválido": uiEvent(t, bus.EventOwnershipTransferChanged,
			map[string]string{"serverId": serverID, "fromUserId": "no-es-uuid", "toUserId": uiMemberID}),
		"rol eliminado sin serverId":             uiEvent(t, bus.EventRoleDeleted, map[string]string{"roleId": channelID}),
		"roles reordenados sin serverId":         uiEvent(t, bus.EventRolesReordered, map[string]string{}),
		"roles reordenados con serverId no uuid": uiEvent(t, bus.EventRolesReordered, map[string]string{"serverId": "no-es-uuid"}),
	}
	for name, event := range cases {
		t.Run(name, func(t *testing.T) {
			servers := &serversStub{}
			memBus := pubsubtest.New()
			memBus.MaxRetries = 3
			rec := &uiRecorder{}
			require.NoError(t, bus.SubscribeUIEvents(context.Background(), memBus, rec, servers, discardLogger))

			require.NoError(t, memBus.Publish(context.Background(), event))

			assert.Empty(t, rec.snapshot(), "un evento inválido no avisa a nadie, ni siquiera a medias")
			assert.Empty(t, servers.asked)
			assert.Len(t, memBus.DeadLettered(), 1)
		})
	}
}

func TestUIEvents_ServerSuspendedFrameIncludesEmptyServerID(t *testing.T) {
	memBus := pubsubtest.New()
	inst := newInstance(t, memBus)
	require.NoError(t, bus.SubscribeUIEvents(context.Background(), memBus, inst.hub,
		&serversStub{members: []string{userID}}, discardLogger))
	client := inst.connectAs(t, userID)

	require.NoError(t, memBus.Publish(context.Background(), uiEvent(t, bus.EventServerSuspended,
		map[string]string{"serverId": serverID})))

	assert.JSONEq(t, `{"type":"invalidate","serverId":"","resources":["server","servers"]}`, readText(t, client))
}

func TestUIEvents_ServerReactivatedFrameMatchesSuspension(t *testing.T) {
	memBus := pubsubtest.New()
	inst := newInstance(t, memBus)
	require.NoError(t, bus.SubscribeUIEvents(context.Background(), memBus, inst.hub,
		&serversStub{members: []string{userID}}, discardLogger))
	client := inst.connectAs(t, userID)

	require.NoError(t, memBus.Publish(context.Background(), uiEvent(t, bus.EventServerReactivated,
		map[string]string{"serverId": serverID})))

	assert.JSONEq(t, `{"type":"invalidate","serverId":"","resources":["server","servers"]}`, readText(t, client))
}

// Es la cola por instancia: el usuario tiene un socket en cada instancia y
// cada una tiene que avisarle al suyo. Con una cola compartida solo uno de los
// dos clientes recibiría el aviso, y en local (una instancia) no se notaría.
func TestUIEvents_EveryInstanceNoticesItsOwnClients(t *testing.T) {
	memBus := pubsubtest.New()
	instanceA := newInstance(t, memBus)
	instanceB := newInstance(t, memBus)
	for _, inst := range []*instance{instanceA, instanceB} {
		require.NoError(t, bus.SubscribeUIEvents(context.Background(), memBus, inst.hub, &serversStub{}, discardLogger))
	}
	// El suscripto a los avisos del servidor recibe el aviso del servidor; el
	// otro cliente, que no está suscripto a nada, el que va a su usuario.
	subscribedA := instanceA.connectSubscribedToNotices(t, serverID)
	subscribedB := instanceB.connectSubscribedToNotices(t, serverID)
	userA := instanceA.connectAs(t, userID)
	userB := instanceB.connectAs(t, userID)

	require.NoError(t, memBus.Publish(context.Background(), uiEvent(t, bus.EventChannelCreated,
		map[string]string{"channelId": channelID, "serverId": serverID})))
	require.NoError(t, memBus.Publish(context.Background(), uiEvent(t, bus.EventPermissionsChanged,
		bus.PermissionsChanged{ServerID: serverID, Members: []bus.MemberPermissions{{UserID: userID, Permissions: 1}}})))

	wantServer := `{"type":"invalidate","serverId":"` + serverID + `","resources":["channels"]}`
	wantUser := `{"type":"invalidate","serverId":"` + serverID + `","resources":["permissions","channels"]}`
	assert.JSONEq(t, wantServer, readText(t, subscribedA))
	assert.JSONEq(t, wantServer, readText(t, subscribedB))
	assert.JSONEq(t, wantUser, readText(t, userA))
	assert.JSONEq(t, wantUser, readText(t, userB))
}

// Quien no está suscripto al servidor no recibe los avisos del servidor, pero
// sí los que le llegan por su usuario: es lo que cubre a quien acaban de
// expulsar o de dejar sin VIEW_CHANNEL.
func TestUIEvents_AUserNotSubscribedToTheServerStillGetsItsOwnNotice(t *testing.T) {
	memBus := pubsubtest.New()
	inst := newInstance(t, memBus)
	require.NoError(t, bus.SubscribeUIEvents(context.Background(), memBus, inst.hub, &serversStub{}, discardLogger))
	kicked := inst.connectAs(t, userID) // conectado, pero ya desuscripto del servidor

	require.NoError(t, memBus.Publish(context.Background(), uiEvent(t, bus.EventMemberLeft,
		map[string]string{"serverId": serverID, "userId": userID, "reason": "kicked"})))

	assert.JSONEq(t, `{"type":"invalidate","resources":["servers"]}`, readText(t, kicked))
}

func readText(t *testing.T, client *websocket.Conn) string {
	t.Helper()
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := client.ReadMessage()
	require.NoError(t, err)
	return string(payload)
}

// Los envelopes que community publicó de verdad (ver
// community_contract_test.go): si cambia la forma de alguno, este test dice
// si el consumer de avisos los sigue entendiendo. Hay que cubrirlos todos:
// channel.updated y server.created no los consume la proyección, pero este
// consumer sí.
func TestUIEvents_CapturedCommunityEvents_AllProduceNotices(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "community-events.json"))
	require.NoError(t, err)
	var bodies []json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &bodies))

	memBus := pubsubtest.New()
	rec := &uiRecorder{}
	require.NoError(t, bus.SubscribeUIEvents(context.Background(), memBus, rec, &serversStub{}, discardLogger))

	for _, body := range bodies {
		var event pubsub.Envelope
		require.NoError(t, json.Unmarshal(body, &event), "%s", body)
		require.NoError(t, event.Validate(), "%s", body)
		require.NoError(t, memBus.Publish(context.Background(), event))
	}

	assert.Empty(t, memBus.DeadLettered())
	// server.created: 1. member.joined x2 y member.left x1: 2 cada uno.
	// channel.created x3, updated x1, deleted x1: 1 cada uno.
	assert.Len(t, rec.snapshot(), 1+2*3+5)
}
