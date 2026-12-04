package bus_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

const (
	testProjectionQueue = "chat.community-projection"
	userID              = "7e0c4b1a-2f3d-4e5f-8a9b-0c1d2e3f4a5b"
)

var occurredAt = time.Date(2026, 9, 21, 12, 0, 0, 0, time.UTC)

// projectionRecorder es una bus.Projection que anota lo que le llega.
// failures hace fallar las primeras N llamadas con un error transitorio,
// para ejercitar los reintentos; stale hace que todo evento se informe como
// viejo (applied=false). IsActiveMember contesta según la última membresía
// anotada.
type projectionRecorder struct {
	mu                 sync.Mutex
	channels           []domain.Channel
	deleted            []string
	memberships        []domain.Membership
	permissions        []memberPermissions
	mutes              []memberMute
	deletedServers     []string
	suspendedServers   []string
	reactivatedServers []string
	occurred           []time.Time
	failures           int
	stale              bool

	// Los borrados de ajustes de notificación (SCRUM-78). forgetFailures hace
	// fallar los próximos N borrados, sin tocar los Apply.
	forgottenMembers  []memberKey
	forgottenServers  []string
	forgottenChannels []string
	forgetFailures    int
}

// memberKey es un usuario en un servidor.
type memberKey struct{ serverID, userID string }

var errMongoDown = errors.New("mongo down")

func (p *projectionRecorder) fail() bool {
	if p.failures > 0 {
		p.failures--
		return true
	}
	return false
}

func (p *projectionRecorder) forgetFails() bool {
	if p.forgetFailures > 0 {
		p.forgetFailures--
		return true
	}
	return false
}

func (p *projectionRecorder) ForgetMemberNotificationSettings(_ context.Context, serverID, userID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.forgetFails() {
		return errMongoDown
	}
	p.forgottenMembers = append(p.forgottenMembers, memberKey{serverID, userID})
	return nil
}

func (p *projectionRecorder) ForgetServerNotificationSettings(_ context.Context, serverID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.forgetFails() {
		return errMongoDown
	}
	p.forgottenServers = append(p.forgottenServers, serverID)
	return nil
}

func (p *projectionRecorder) ForgetChannelNotificationSettings(_ context.Context, channelID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.forgetFails() {
		return errMongoDown
	}
	p.forgottenChannels = append(p.forgottenChannels, channelID)
	return nil
}

func (p *projectionRecorder) ApplyChannelCreated(_ context.Context, ch domain.Channel, at time.Time) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail() {
		return false, errMongoDown
	}
	p.channels = append(p.channels, ch)
	p.occurred = append(p.occurred, at)
	return true, nil
}

func (p *projectionRecorder) ApplyChannelDeleted(_ context.Context, channelID string, at time.Time) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail() {
		return false, errMongoDown
	}
	p.deleted = append(p.deleted, channelID)
	p.occurred = append(p.occurred, at)
	return true, nil
}

func (p *projectionRecorder) ApplyServerDeleted(_ context.Context, serverID string, at time.Time) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail() {
		return false, errMongoDown
	}
	p.deletedServers = append(p.deletedServers, serverID)
	p.occurred = append(p.occurred, at)
	return !p.stale, nil
}

func (p *projectionRecorder) ApplyServerSuspended(_ context.Context, serverID string, at time.Time) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail() {
		return false, errMongoDown
	}
	p.suspendedServers = append(p.suspendedServers, serverID)
	p.occurred = append(p.occurred, at)
	return !p.stale, nil
}

func (p *projectionRecorder) ApplyServerReactivated(_ context.Context, serverID string, at time.Time) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail() {
		return false, errMongoDown
	}
	p.reactivatedServers = append(p.reactivatedServers, serverID)
	p.occurred = append(p.occurred, at)
	return !p.stale, nil
}

func (p *projectionRecorder) ApplyMembership(_ context.Context, m domain.Membership, at time.Time) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail() {
		return false, errMongoDown
	}
	p.memberships = append(p.memberships, m)
	p.occurred = append(p.occurred, at)
	return !p.stale, nil
}

// memberPermissions es un ApplyMemberAccess registrado.
type memberPermissions struct {
	serverID    string
	userID      string
	permissions int64
	// roleIDs es nil si el evento no traía roleIds.
	roleIDs *[]string
}

func (p *projectionRecorder) ApplyMemberAccess(
	_ context.Context, serverID, userID string, permissions int64, roleIDs *[]string, at time.Time,
) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail() {
		return false, errMongoDown
	}
	p.permissions = append(p.permissions, memberPermissions{serverID, userID, permissions, roleIDs})
	p.occurred = append(p.occurred, at)
	return !p.stale, nil
}

// memberMute es un ApplyMemberMute registrado. mutedUntil nil es un unmuted.
type memberMute struct {
	serverID   string
	userID     string
	mutedUntil *time.Time
}

func (p *projectionRecorder) ApplyMemberMute(
	_ context.Context, serverID, userID string, mutedUntil *time.Time, at time.Time,
) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail() {
		return false, errMongoDown
	}
	p.mutes = append(p.mutes, memberMute{serverID, userID, mutedUntil})
	p.occurred = append(p.occurred, at)
	return !p.stale, nil
}

func (p *projectionRecorder) IsActiveMember(_ context.Context, serverID, userID string) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.isActive(serverID, userID), nil
}

// CanViewServer replica la regla de la proyección real: miembro activo y con
// VIEW_CHANNEL.
func (p *projectionRecorder) CanViewServer(_ context.Context, serverID, userID string) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.isActive(serverID, userID) {
		return false, nil
	}
	return domain.HasPermission(p.lastPermissions(serverID, userID), domain.PermissionViewChannel), nil
}

// ActiveServers cumple bus.UserServersReader. Estos tests no miran los avisos
// de perfil, que son los únicos que lo usan: ver ui_events_test.go.
func (p *projectionRecorder) ActiveServers(context.Context, string) ([]string, error) {
	return nil, nil
}

func (p *projectionRecorder) ServerMembers(context.Context, string) ([]string, error) {
	return nil, nil
}
func (p *projectionRecorder) MemberServers(context.Context, string) ([]string, error) {
	return nil, nil
}

func (p *projectionRecorder) MembersWithPermission(context.Context, string, int64) ([]string, error) {
	return nil, nil
}

func (p *projectionRecorder) isActive(serverID, userID string) bool {
	for i := len(p.memberships) - 1; i >= 0; i-- {
		if m := p.memberships[i]; m.ServerID == serverID && m.UserID == userID {
			return m.Status == domain.MembershipActive
		}
	}
	return false
}

func (p *projectionRecorder) lastPermissions(serverID, userID string) int64 {
	for i := len(p.permissions) - 1; i >= 0; i-- {
		if e := p.permissions[i]; e.serverID == serverID && e.userID == userID {
			return e.permissions
		}
	}
	return 0
}

func (p *projectionRecorder) calls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.channels) + len(p.deleted) + len(p.memberships) + len(p.permissions) + len(p.mutes) + len(p.deletedServers) + len(p.suspendedServers) + len(p.reactivatedServers)
}

func communityEvent(t *testing.T, eventType string, data any) pubsub.Envelope {
	t.Helper()
	event, err := pubsub.NewEnvelope(eventType, "community", data, pubsub.WithOccurredAt(occurredAt))
	require.NoError(t, err)
	return event
}

func subscribedProjection(t *testing.T, memBus *pubsubtest.Bus) *projectionRecorder {
	t.Helper()
	proj := &projectionRecorder{}
	require.NoError(t, bus.SubscribeCommunityProjection(context.Background(), memBus, testProjectionQueue, proj, discardLogger, &bannedWordProjectionRecorder{}))
	return proj
}

type bannedWordProjectionRecorder struct {
	serverID   string
	wordID     string
	word       string
	prohibited bool
	occurredAt time.Time
	forgotten  []string
	err        error
}

func (p *bannedWordProjectionRecorder) ApplyBannedWord(
	_ context.Context, serverID, wordID, word string, prohibited bool, occurredAt time.Time,
) (bool, error) {
	p.serverID, p.wordID, p.word, p.prohibited, p.occurredAt = serverID, wordID, word, prohibited, occurredAt
	return true, p.err
}

func (p *bannedWordProjectionRecorder) ForgetServerBannedWords(_ context.Context, serverID string) error {
	p.forgotten = append(p.forgotten, serverID)
	return p.err
}

func TestCommunityProjection_BannedWordCreatedAndDeleted(t *testing.T) {
	memBus := pubsubtest.New()
	bannedWords := &bannedWordProjectionRecorder{}
	require.NoError(t, bus.SubscribeCommunityProjection(
		context.Background(), memBus, testProjectionQueue, &projectionRecorder{}, discardLogger, bannedWords,
	))

	for _, event := range []struct {
		eventType  string
		prohibited bool
	}{
		{bus.EventBannedWordCreated, true},
		{bus.EventBannedWordDeleted, false},
	} {
		require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, event.eventType, bus.BannedWordChanged{
			ServerID: strings.ToUpper(serverID), WordID: "word-123", Word: "  spam  ",
		})))
		assert.Equal(t, serverID, bannedWords.serverID)
		assert.Equal(t, "word-123", bannedWords.wordID)
		assert.Equal(t, "spam", bannedWords.word)
		assert.Equal(t, event.prohibited, bannedWords.prohibited)
		assert.True(t, occurredAt.Equal(bannedWords.occurredAt))
	}
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjection_ServerDeletedForgetsBannedWords(t *testing.T) {
	memBus := pubsubtest.New()
	proj := &projectionRecorder{}
	bannedWords := &bannedWordProjectionRecorder{}
	require.NoError(t, bus.SubscribeCommunityProjection(
		context.Background(), memBus, testProjectionQueue, proj, discardLogger, bannedWords,
	))

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventServerDeleted, bus.ServerDeleted{ServerID: serverID})))

	assert.Equal(t, []string{serverID}, bannedWords.forgotten)
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjectionQueue_IsNamedAfterTheService(t *testing.T) {
	assert.Equal(t, "chat.community-projection", bus.CommunityProjectionQueue("chat"))
}

func TestCommunityProjection_ChannelCreated_AppliesChannelWithOccurredAt(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventChannelCreated, bus.ChannelCreated{
		ChannelID: channelID, ServerID: serverID, Name: "general", Type: "text",
	})))

	require.Len(t, proj.channels, 1)
	assert.Equal(t, domain.Channel{ID: channelID, ServerID: serverID, Name: "general", Type: "text"}, proj.channels[0])
	assert.True(t, occurredAt.Equal(proj.occurred[0]), "lo que ordena la proyección es el occurredAt del evento, no cuándo llegó")
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjection_ChannelDeleted_AppliesDeletion(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventChannelDeleted, bus.ChannelDeleted{ChannelID: channelID})))

	assert.Equal(t, []string{channelID}, proj.deleted)
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjection_MemberJoinedAndLeft_MapToMembershipStatus(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberJoined, bus.MemberChanged{ServerID: serverID, UserID: userID})))
	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberLeft, bus.MemberChanged{ServerID: serverID, UserID: userID})))

	assert.Equal(t, []domain.Membership{
		{ServerID: serverID, UserID: userID, Status: domain.MembershipActive},
		{ServerID: serverID, UserID: userID, Status: domain.MembershipLeft},
	}, proj.memberships)
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjection_UppercaseUUIDs_AreCanonicalized(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberJoined, bus.MemberChanged{
		ServerID: strings.ToUpper(serverID), UserID: strings.ToUpper(userID),
	})))

	require.Len(t, proj.memberships, 1)
	assert.Equal(t, serverID, proj.memberships[0].ServerID, "el _id de la membresía se arma con el id canónico, igual que la búsqueda")
	assert.Equal(t, userID, proj.memberships[0].UserID)
}

func TestCommunityProjection_InvalidPayload_GoesToDeadLetterWithoutRetries(t *testing.T) {
	cases := map[string]pubsub.Envelope{
		"channelId que no es uuid":                communityEvent(t, bus.EventChannelCreated, bus.ChannelCreated{ChannelID: "general", ServerID: serverID}),
		"serverId faltante":                       communityEvent(t, bus.EventChannelCreated, bus.ChannelCreated{ChannelID: channelID}),
		"userId faltante":                         communityEvent(t, bus.EventMemberJoined, bus.MemberChanged{ServerID: serverID}),
		"deleted sin channelId":                   communityEvent(t, bus.EventChannelDeleted, bus.ChannelDeleted{}),
		"serverId que no es string":               communityEvent(t, bus.EventMemberLeft, map[string]any{"serverId": 123, "userId": userID}),
		"server.deleted sin serverId":             communityEvent(t, bus.EventServerDeleted, bus.ServerDeleted{}),
		"server.deleted con serverId no uuid":     communityEvent(t, bus.EventServerDeleted, map[string]string{"serverId": "no-es-uuid"}),
		"server.suspended sin serverId":           communityEvent(t, bus.EventServerSuspended, bus.ServerSuspended{}),
		"server.suspended con serverId no uuid":   communityEvent(t, bus.EventServerSuspended, map[string]string{"serverId": "no-es-uuid"}),
		"server.reactivated sin serverId":         communityEvent(t, bus.EventServerReactivated, bus.ServerReactivated{}),
		"server.reactivated con serverId no uuid": communityEvent(t, bus.EventServerReactivated, map[string]string{"serverId": "no-es-uuid"}),
		"muted sin mutedUntil":                    communityEvent(t, bus.EventMemberMuted, map[string]string{"serverId": serverID, "userId": userID}),
		"muted con userId que no es uuid":         communityEvent(t, bus.EventMemberMuted, bus.MemberMuted{ServerID: serverID, UserID: "no-es-uuid", MutedUntil: occurredAt}),
		"muted con serverId que no es uuid":       communityEvent(t, bus.EventMemberMuted, bus.MemberMuted{ServerID: "no-es-uuid", UserID: userID, MutedUntil: occurredAt}),
		"unmuted con userId que no es uuid":       communityEvent(t, bus.EventMemberUnmuted, bus.MemberUnmuted{ServerID: serverID, UserID: "no-es-uuid"}),
		"muted con mutedUntil que no es fecha":    communityEvent(t, bus.EventMemberMuted, map[string]string{"serverId": serverID, "userId": userID, "mutedUntil": "mañana"}),
		"permisos con un userId que no es uuid": communityEvent(t, bus.EventPermissionsChanged, bus.PermissionsChanged{
			ServerID: serverID,
			Members:  []bus.MemberPermissions{{UserID: "no-soy-un-uuid", Permissions: 1}},
		}),
		"permisos con un roleId que no es uuid": communityEvent(t, bus.EventPermissionsChanged, map[string]any{
			"serverId": serverID,
			"members":  []map[string]any{{"userId": userID, "permissions": 1, "roleIds": []string{"no-soy-un-uuid"}}},
		}),
	}
	for name, event := range cases {
		t.Run(name, func(t *testing.T) {
			memBus := pubsubtest.New()
			memBus.MaxRetries = 3
			proj := subscribedProjection(t, memBus)

			require.NoError(t, memBus.Publish(context.Background(), event))

			assert.Zero(t, proj.calls(), "un payload inválido no llega a la proyección")
			assert.Len(t, memBus.DeadLettered(), 1, "reintentarlo no lo arregla: va directo a la DLQ")
		})
	}
}

func TestCommunityProjection_TransientProjectionError_IsRetried(t *testing.T) {
	memBus := pubsubtest.New()
	memBus.MaxRetries = 2
	proj := subscribedProjection(t, memBus)
	proj.failures = 1

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberJoined, bus.MemberChanged{ServerID: serverID, UserID: userID})))

	assert.Len(t, proj.memberships, 1)
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjection_ChannelUpdated_IsNotConsumed(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	event, err := pubsub.NewEnvelope("community.channel.updated", "community", map[string]string{"channelId": channelID, "name": "renombrado"})
	require.NoError(t, err)
	require.NoError(t, memBus.Publish(context.Background(), event))

	assert.Zero(t, proj.calls())
	assert.Empty(t, memBus.DeadLettered(), "no es un error: la cola ni siquiera está bindeada a ese evento")
}

func TestCommunityProjection_SharedQueue_EachEventIsAppliedByOneInstance(t *testing.T) {
	memBus := pubsubtest.New()
	instanceA := subscribedProjection(t, memBus)
	instanceB := subscribedProjection(t, memBus)

	for i := 0; i < 4; i++ {
		require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberJoined, bus.MemberChanged{ServerID: serverID, UserID: userID})))
	}

	assert.Equal(t, 4, instanceA.calls()+instanceB.calls(), "cola compartida: cada evento lo aplica una sola instancia")
	assert.Equal(t, 2, instanceA.calls())
	assert.Equal(t, 2, instanceB.calls())
}

func TestSubscribeCommunityProjection_SubscribeFailureIsReturned(t *testing.T) {
	err := bus.SubscribeCommunityProjection(context.Background(), failingBus{}, testProjectionQueue, &projectionRecorder{}, discardLogger, &bannedWordProjectionRecorder{})

	require.Error(t, err)
	assert.ErrorIs(t, err, errBrokerDown)
}

func TestSubscribeCommunityProjection_RequiresBannedWordProjection(t *testing.T) {
	memBus := pubsubtest.New()

	err := bus.SubscribeCommunityProjection(context.Background(), memBus, testProjectionQueue, &projectionRecorder{}, discardLogger, nil)

	require.ErrorContains(t, err, "banned word projection is not configured")
}

// --- community.member.permissions-changed (ADR-0011, SCRUM-61 paso 6) ---

func TestCommunityProjection_PermissionsChanged_AppliesEveryMember(t *testing.T) {
	// Un evento por servidor con todos los miembros afectados, no uno por
	// miembro: editar un rol que tienen cincuenta personas publica uno solo.
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)
	other := uuid.NewString()

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventPermissionsChanged, bus.PermissionsChanged{
		ServerID: serverID,
		Members: []bus.MemberPermissions{
			{UserID: userID, Permissions: domain.PermissionViewChannel | domain.PermissionSendMessages},
			{UserID: other, Permissions: domain.PermissionViewChannel},
		},
	})))

	require.Len(t, proj.permissions, 2)
	assert.Equal(t, memberPermissions{serverID, userID, domain.PermissionViewChannel | domain.PermissionSendMessages, nil}, proj.permissions[0])
	assert.Equal(t, memberPermissions{serverID, other, domain.PermissionViewChannel, nil}, proj.permissions[1])
}

func TestCommunityProjection_PermissionsChanged_RelaysOnePerMember(t *testing.T) {
	// El relevo es por (servidor, usuario), así que un evento con dos
	// miembros publica dos: cada uno puede estar conectado a otra instancia.
	memBus := pubsubtest.New()
	subscribedProjection(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventPermissionsChanged, bus.PermissionsChanged{
		ServerID: serverID,
		Members: []bus.MemberPermissions{
			{UserID: userID, Permissions: domain.PermissionViewChannel},
			{UserID: uuid.NewString(), Permissions: 0},
		},
	})))

	assert.Len(t, memBus.PublishedOf(bus.EventMembershipChanged), 2)
}

func TestCommunityProjection_PermissionsChanged_WithoutMembers_IsAccepted(t *testing.T) {
	// community no debería publicarlo vacío, pero si lo hace no es un payload
	// inválido: no hay nada que aplicar y no tiene que ir a la DLQ.
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventPermissionsChanged, bus.PermissionsChanged{
		ServerID: serverID,
	})))

	assert.Empty(t, proj.permissions)
	assert.Empty(t, memBus.PublishedOf(bus.EventMembershipChanged))
}

// --- community.server.deleted / community.server.delete ---

func TestCommunityProjection_ServerDeleted_AppliesServerDeletion(t *testing.T) {
	for _, eventType := range []string{bus.EventServerDeleted} {
		t.Run(eventType, func(t *testing.T) {
			memBus := pubsubtest.New()
			proj := subscribedProjection(t, memBus)

			require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, eventType, bus.ServerDeleted{ServerID: serverID})))

			assert.Equal(t, []string{serverID}, proj.deletedServers)
			assert.Empty(t, memBus.DeadLettered())
		})
	}
}

func TestCommunityProjection_ServerSuspended_AppliesSuspensionWithoutDeletingData(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventServerSuspended,
		bus.ServerSuspended{ServerID: serverID})))

	assert.Equal(t, []string{serverID}, proj.suspendedServers)
	assert.Empty(t, proj.deletedServers)
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjection_ServerReactivated_AppliesReactivation(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventServerReactivated,
		bus.ServerReactivated{ServerID: serverID})))

	assert.Equal(t, []string{serverID}, proj.reactivatedServers)
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjection_ServerDeleted_TransientError_IsRetried(t *testing.T) {
	memBus := pubsubtest.New()
	memBus.MaxRetries = 2
	proj := subscribedProjection(t, memBus)
	proj.failures = 1

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventServerDeleted, bus.ServerDeleted{ServerID: serverID})))

	assert.Len(t, proj.deletedServers, 1)
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjection_MemberMuted_AppliesMutedUntilInUTC(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)
	// Una hora con offset: la proyección guarda siempre el mismo instante en UTC.
	until := time.Date(2026, 11, 22, 10, 0, 0, 0, time.FixedZone("ART", -3*60*60))

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberMuted, bus.MemberMuted{
		ServerID: serverID, UserID: userID, MutedUntil: until,
	})))

	require.Len(t, proj.mutes, 1)
	got := proj.mutes[0]
	assert.Equal(t, serverID, got.serverID)
	assert.Equal(t, userID, got.userID)
	require.NotNil(t, got.mutedUntil)
	assert.True(t, until.Equal(*got.mutedUntil))
	assert.Equal(t, time.UTC, got.mutedUntil.Location())
	assert.True(t, occurredAt.Equal(proj.occurred[0]), "lo que ordena la proyección es el occurredAt del evento")
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjection_MemberUnmuted_AppliesNilMutedUntil(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberUnmuted, bus.MemberUnmuted{
		ServerID: strings.ToUpper(serverID), UserID: strings.ToUpper(userID),
	})))

	assert.Equal(t, []memberMute{{serverID: serverID, userID: userID, mutedUntil: nil}}, proj.mutes,
		"ids canónicos y mutedUntil nil")
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjection_MemberMuteEvents_DoNotPublishTheMembershipRelay(t *testing.T) {
	memBus := pubsubtest.New()
	subscribedProjection(t, memBus)
	until := occurredAt.Add(time.Hour)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberMuted, bus.MemberMuted{
		ServerID: serverID, UserID: userID, MutedUntil: until,
	})))
	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberUnmuted, bus.MemberUnmuted{
		ServerID: serverID, UserID: userID,
	})))

	assert.Empty(t, memBus.PublishedOf(bus.EventMembershipChanged), "las suscripciones no cambian con un silencio")
}

func TestCommunityProjection_MemberMuted_StaleEventIsNotAnError(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)
	proj.stale = true

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberMuted, bus.MemberMuted{
		ServerID: serverID, UserID: userID, MutedUntil: occurredAt.Add(time.Hour),
	})))

	assert.Len(t, proj.mutes, 1)
	assert.Empty(t, memBus.DeadLettered())
}
