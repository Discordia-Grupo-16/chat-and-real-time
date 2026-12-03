package bus_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// --- El relevo que publica la proyección ---

func TestCommunityProjection_MemberEvents_AreRelayedAsMembershipChanged(t *testing.T) {
	for _, eventType := range []string{bus.EventMemberJoined, bus.EventMemberLeft} {
		t.Run(eventType, func(t *testing.T) {
			memBus := pubsubtest.New()
			subscribedProjection(t, memBus)
			cause := communityEvent(t, eventType, bus.MemberChanged{ServerID: serverID, UserID: userID})

			require.NoError(t, memBus.Publish(context.Background(), cause))

			relays := memBus.PublishedOf(bus.EventMembershipChanged)
			require.Len(t, relays, 1)
			relay := relays[0]
			assert.Equal(t, "chat", relay.Producer)
			assert.Equal(t, cause.EventID, relay.CausationID, "el relevo es consecuencia del evento de community")
			assert.Equal(t, cause.CorrelationID, relay.CorrelationID)
			var data bus.MembershipChanged
			require.NoError(t, relay.UnmarshalData(&data))
			assert.Equal(t, bus.MembershipChanged{ServerID: serverID, UserID: userID}, data)
		})
	}
}

func TestCommunityProjection_StaleMemberEvent_IsStillRelayed(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)
	proj.stale = true

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberJoined, bus.MemberChanged{ServerID: serverID, UserID: userID})))

	assert.Len(t, memBus.PublishedOf(bus.EventMembershipChanged), 1,
		"si un reintento encuentra la proyección ya aplicada, el relevo tiene que salir igual")
}

func TestCommunityProjection_ChannelEvents_AreNotRelayed(t *testing.T) {
	memBus := pubsubtest.New()
	subscribedProjection(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventChannelCreated, bus.ChannelCreated{ChannelID: channelID, ServerID: serverID})))
	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventChannelDeleted, bus.ChannelDeleted{ChannelID: channelID})))

	assert.Empty(t, memBus.PublishedOf(bus.EventMembershipChanged),
		"la suscripción es por servidor: un canal nuevo o borrado no cambia a quién le llega qué")
}

// relayFailingBus es el bus en memoria con el publish del relevo fallando
// las primeras relayFailures veces.
type relayFailingBus struct {
	*pubsubtest.Bus
	mu            sync.Mutex
	relayFailures int
}

func (b *relayFailingBus) Publish(ctx context.Context, event pubsub.Envelope) error {
	if event.EventType == bus.EventMembershipChanged {
		b.mu.Lock()
		fail := b.relayFailures > 0
		if fail {
			b.relayFailures--
		}
		b.mu.Unlock()
		if fail {
			return errBrokerDown
		}
	}
	return b.Bus.Publish(ctx, event)
}

func TestCommunityProjection_RelayPublishFailure_IsRetried(t *testing.T) {
	inner := pubsubtest.New()
	inner.MaxRetries = 2
	flaky := &relayFailingBus{Bus: inner, relayFailures: 1}
	require.NoError(t, bus.SubscribeCommunityProjection(context.Background(), flaky, testProjectionQueue, &projectionRecorder{}, discardLogger, &bannedWordProjectionRecorder{}))

	require.NoError(t, flaky.Publish(context.Background(), communityEvent(t, bus.EventMemberJoined, bus.MemberChanged{ServerID: serverID, UserID: userID})))

	assert.Len(t, inner.PublishedOf(bus.EventMembershipChanged), 1, "el reintento publica el relevo que falló")
	assert.Empty(t, inner.DeadLettered())
}

// --- El consumer del relevo en cada instancia ---

// usersRecorder es un bus.ConnectedUsers que anota qué le piden.
type usersRecorder struct {
	mu                 sync.Mutex
	connected          map[string]bool
	subscribed         []string
	unsubscribed       []string
	noticeSubscribed   []string
	noticeUnsubscribed []string
}

func (u *usersRecorder) SubscribeUserNotices(userID, serverID string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.noticeSubscribed = append(u.noticeSubscribed, userID+":"+serverID)
}

func (u *usersRecorder) UnsubscribeUserNotices(userID, serverID string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.noticeUnsubscribed = append(u.noticeUnsubscribed, userID+":"+serverID)
}

func (u *usersRecorder) HasUser(userID string) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.connected[userID]
}

func (u *usersRecorder) SubscribeUser(userID, serverID string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.subscribed = append(u.subscribed, userID+":"+serverID)
}

func (u *usersRecorder) UnsubscribeUser(userID, serverID string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.unsubscribed = append(u.unsubscribed, userID+":"+serverID)
}

// membersStub es un bus.MembershipReader con respuesta fija. failures hace
// fallar las primeras N lecturas.
type membersStub struct {
	mu       sync.Mutex
	active   bool
	member   bool
	failures int
	reads    int
}

func (m *membersStub) CanViewServer(context.Context, string, string) (bool, error) {
	return m.read(m.active)
}

func (m *membersStub) IsActiveMember(context.Context, string, string) (bool, error) {
	return m.read(m.member || m.active)
}

func (m *membersStub) read(answer bool) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reads++
	if m.failures > 0 {
		m.failures--
		return false, errMongoDown
	}
	return answer, nil
}

// Las dos suscripciones siguen a la proyección por separado: los avisos piden
// ser miembro activo y los mensajes, además, VIEW_CHANNEL (ADR-0019).
func TestMembershipRelay_KeepsBothSubscriptions(t *testing.T) {
	sub := []string{userID + ":" + serverID}
	cases := map[string]struct {
		member, canView      bool
		messages, noMessages []string
		notices, noNotices   []string
	}{
		"miembro con VIEW_CHANNEL": {member: true, canView: true, messages: sub, notices: sub},
		"miembro sin VIEW_CHANNEL": {member: true, canView: false, noMessages: sub, notices: sub},
		"ya no es miembro":         {member: false, canView: false, noMessages: sub, noNotices: sub},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			memBus := pubsubtest.New()
			users := &usersRecorder{connected: map[string]bool{userID: true}}
			members := &membersStub{member: tc.member, active: tc.canView}
			require.NoError(t, bus.SubscribeMembershipChanged(context.Background(), memBus, users, members, discardLogger))

			require.NoError(t, memBus.Publish(context.Background(), relayEvent(t, bus.MembershipChanged{ServerID: serverID, UserID: userID})))

			assert.Equal(t, tc.messages, users.subscribed)
			assert.Equal(t, tc.noMessages, users.unsubscribed)
			assert.Equal(t, tc.notices, users.noticeSubscribed)
			assert.Equal(t, tc.noNotices, users.noticeUnsubscribed)
		})
	}
}

func relayEvent(t *testing.T, data any) pubsub.Envelope {
	t.Helper()
	event, err := pubsub.NewEnvelope(bus.EventMembershipChanged, "chat", data)
	require.NoError(t, err)
	return event
}

func TestMembershipRelay_UserNotConnectedHere_IsIgnoredWithoutReadingProjection(t *testing.T) {
	memBus := pubsubtest.New()
	users := &usersRecorder{connected: map[string]bool{}}
	members := &membersStub{active: true}
	require.NoError(t, bus.SubscribeMembershipChanged(context.Background(), memBus, users, members, discardLogger))

	require.NoError(t, memBus.Publish(context.Background(), relayEvent(t, bus.MembershipChanged{ServerID: serverID, UserID: userID})))

	assert.Zero(t, members.reads, "la instancia que no tiene al usuario no toca Mongo")
	assert.Empty(t, users.subscribed)
	assert.Empty(t, users.unsubscribed)
}

func TestMembershipRelay_ConnectedUser_FollowsTheProjection(t *testing.T) {
	cases := map[string]struct {
		active           bool
		wantSubscribed   []string
		wantUnsubscribed []string
	}{
		"miembro activo: se suscribe":     {active: true, wantSubscribed: []string{userID + ":" + serverID}},
		"ya no es miembro: se desuscribe": {active: false, wantUnsubscribed: []string{userID + ":" + serverID}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			memBus := pubsubtest.New()
			users := &usersRecorder{connected: map[string]bool{userID: true}}
			require.NoError(t, bus.SubscribeMembershipChanged(context.Background(), memBus, users, &membersStub{active: tc.active}, discardLogger))

			require.NoError(t, memBus.Publish(context.Background(), relayEvent(t, bus.MembershipChanged{ServerID: serverID, UserID: userID})))

			assert.Equal(t, tc.wantSubscribed, users.subscribed)
			assert.Equal(t, tc.wantUnsubscribed, users.unsubscribed)
		})
	}
}

func TestMembershipRelay_ProjectionReadError_IsRetried(t *testing.T) {
	memBus := pubsubtest.New()
	memBus.MaxRetries = 1
	users := &usersRecorder{connected: map[string]bool{userID: true}}
	require.NoError(t, bus.SubscribeMembershipChanged(context.Background(), memBus, users, &membersStub{active: true, failures: 1}, discardLogger))

	require.NoError(t, memBus.Publish(context.Background(), relayEvent(t, bus.MembershipChanged{ServerID: serverID, UserID: userID})))

	assert.Len(t, users.subscribed, 1)
	assert.Empty(t, memBus.DeadLettered())
}

func TestMembershipRelay_InvalidPayload_IsDroppedWithoutRetries(t *testing.T) {
	memBus := pubsubtest.New()
	memBus.MaxRetries = 3
	users := &usersRecorder{connected: map[string]bool{userID: true}}
	members := &membersStub{active: true}
	require.NoError(t, bus.SubscribeMembershipChanged(context.Background(), memBus, users, members, discardLogger))

	require.NoError(t, memBus.Publish(context.Background(), relayEvent(t, map[string]string{"serverId": "no-es-uuid", "userId": userID})))

	assert.Zero(t, members.reads)
	assert.Len(t, memBus.DeadLettered(), 1)
}

func TestMembershipRelay_EveryInstanceReceivesIt(t *testing.T) {
	memBus := pubsubtest.New()
	onA := &usersRecorder{connected: map[string]bool{}}
	onB := &usersRecorder{connected: map[string]bool{userID: true}}
	require.NoError(t, bus.SubscribeMembershipChanged(context.Background(), memBus, onA, &membersStub{active: true}, discardLogger))
	require.NoError(t, bus.SubscribeMembershipChanged(context.Background(), memBus, onB, &membersStub{active: true}, discardLogger))

	require.NoError(t, memBus.Publish(context.Background(), relayEvent(t, bus.MembershipChanged{ServerID: serverID, UserID: userID})))

	assert.Empty(t, onA.subscribed, "A no tiene al usuario")
	assert.Len(t, onB.subscribed, 1, "cola por instancia: B también lo recibe y es la que suscribe")
}

// --- De punta a punta, con hubs reales sobre el bus en memoria ---

// TestRelay_JoinAndLeaveUpdateLiveSubscriptions recorre el camino completo
// con dos instancias: el usuario está conectado a B sin suscripciones;
// community publica member.joined y permissions-changed —los dos, como hace
// al aceptar una invitación—; los aplica una sola instancia (cola
// compartida), el relevo llega a las dos y B suscribe la conexión; un
// mensaje del servidor le llega. Después member.left lo desuscribe.
//
// Hacen falta los dos eventos: ser miembro no alcanza sin VIEW_CHANNEL
// (ADR-0011), y por eso el join solo no suscribe a nadie.
func TestRelay_JoinAndLeaveUpdateLiveSubscriptions(t *testing.T) {
	memBus := pubsubtest.New()
	proj := &projectionRecorder{}
	instanceA := newInstance(t, memBus)
	instanceB := newInstance(t, memBus)
	for _, inst := range []*instance{instanceA, instanceB} {
		require.NoError(t, bus.SubscribeCommunityProjection(context.Background(), memBus, testProjectionQueue, proj, discardLogger, &bannedWordProjectionRecorder{}))
		require.NoError(t, bus.SubscribeMembershipChanged(context.Background(), memBus, inst.hub, proj, discardLogger))
	}

	client := instanceB.connectAs(t, userID)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberJoined, bus.MemberChanged{ServerID: serverID, UserID: userID})))
	assert.Len(t, proj.memberships, 1, "la proyección la aplica una sola instancia")

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventPermissionsChanged, bus.PermissionsChanged{
		ServerID: serverID,
		Members:  []bus.MemberPermissions{{UserID: userID, Permissions: viewAndSend}},
	})))
	assert.Len(t, proj.permissions, 1, "los permisos también los aplica una sola instancia")

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))
	assert.Equal(t, "hola", readFrame(t, client)["content"], "después del join el usuario recibe los mensajes del servidor")

	left, err := pubsub.NewEnvelope(bus.EventMemberLeft, "community", bus.MemberChanged{ServerID: serverID, UserID: userID},
		pubsub.WithOccurredAt(occurredAt.Add(time.Second)))
	require.NoError(t, err)
	require.NoError(t, memBus.Publish(context.Background(), left))

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))
	_ = client.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, _, err = client.ReadMessage()
	assert.Error(t, err, "después de abandonar el servidor no le llega nada más")
}

// signalingHub es un bus.Hub real que avisa cada vez que el relevo suscribe
// a un usuario, para que los tests contra un broker real sepan cuándo
// publicar sin polling.
type signalingHub struct {
	*realtime.Hub
	subscribed chan string
}

func newSignalingHub(hub *realtime.Hub) *signalingHub {
	return &signalingHub{Hub: hub, subscribed: make(chan string, 8)}
}

func (h *signalingHub) SubscribeUser(userID, serverID string) {
	h.Hub.SubscribeUser(userID, serverID)
	h.subscribed <- userID
}

// viewAndSend es el permiso de un miembro común: ve los canales y escribe.
const viewAndSend = domain.PermissionViewChannel | domain.PermissionSendMessages

// TestRelay_LosingViewChannelUnsubscribesAConnectedUser es el caso que el
// paso 6 de SCRUM-61 tiene que cubrir: quitarle VIEW_CHANNEL a alguien que
// está conectado tiene que cortarle los mensajes en vivo, sin que deje de ser
// miembro y sin que reconecte.
func TestRelay_LosingViewChannelUnsubscribesAConnectedUser(t *testing.T) {
	memBus := pubsubtest.New()
	proj := &projectionRecorder{}
	instance := newInstance(t, memBus)
	require.NoError(t, bus.SubscribeCommunityProjection(context.Background(), memBus, testProjectionQueue, proj, discardLogger, &bannedWordProjectionRecorder{}))
	require.NoError(t, bus.SubscribeMembershipChanged(context.Background(), memBus, instance.hub, proj, discardLogger))

	client := instance.connectAs(t, userID)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberJoined, bus.MemberChanged{ServerID: serverID, UserID: userID})))
	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventPermissionsChanged, bus.PermissionsChanged{
		ServerID: serverID,
		Members:  []bus.MemberPermissions{{UserID: userID, Permissions: viewAndSend}},
	})))
	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))
	assert.Equal(t, "hola", readFrame(t, client)["content"], "con VIEW_CHANNEL recibe")

	// Le queda SEND_MESSAGES pero pierde VIEW_CHANNEL: sigue siendo miembro.
	revoked, err := pubsub.NewEnvelope(bus.EventPermissionsChanged, "community", bus.PermissionsChanged{
		ServerID: serverID,
		Members:  []bus.MemberPermissions{{UserID: userID, Permissions: domain.PermissionSendMessages}},
	}, pubsub.WithOccurredAt(occurredAt.Add(time.Second)))
	require.NoError(t, err)
	require.NoError(t, memBus.Publish(context.Background(), revoked))

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))
	_ = client.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, _, err = client.ReadMessage()
	assert.Error(t, err, "sin VIEW_CHANNEL no le llega nada, aunque siga siendo miembro")
}

// TestRelay_RegainingViewChannelResubscribes es la vuelta: el relevo relee la
// proyección, así que recuperar el permiso vuelve a suscribir sin reconectar.
func TestRelay_RegainingViewChannelResubscribes(t *testing.T) {
	memBus := pubsubtest.New()
	proj := &projectionRecorder{}
	instance := newInstance(t, memBus)
	require.NoError(t, bus.SubscribeCommunityProjection(context.Background(), memBus, testProjectionQueue, proj, discardLogger, &bannedWordProjectionRecorder{}))
	require.NoError(t, bus.SubscribeMembershipChanged(context.Background(), memBus, instance.hub, proj, discardLogger))

	client := instance.connectAs(t, userID)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberJoined, bus.MemberChanged{ServerID: serverID, UserID: userID})))
	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventPermissionsChanged, bus.PermissionsChanged{
		ServerID: serverID,
		Members:  []bus.MemberPermissions{{UserID: userID, Permissions: 0}},
	})))

	granted, err := pubsub.NewEnvelope(bus.EventPermissionsChanged, "community", bus.PermissionsChanged{
		ServerID: serverID,
		Members:  []bus.MemberPermissions{{UserID: userID, Permissions: viewAndSend}},
	}, pubsub.WithOccurredAt(occurredAt.Add(time.Second)))
	require.NoError(t, err)
	require.NoError(t, memBus.Publish(context.Background(), granted))

	require.NoError(t, bus.NewPublisher(memBus).PublishMessageSent(context.Background(), sampleMessage(), testCorrelationID))
	assert.Equal(t, "hola", readFrame(t, client)["content"], "recuperar VIEW_CHANNEL vuelve a suscribir")
}
