package bus_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/voice"
)

const testVoiceAccessQueue = "chat.voice-access"

var _ bus.VoiceAccessCutter = (*voice.Service)(nil)

var errCutterDown = errors.New("livekit down")

// cutterRecorder es un bus.VoiceAccessCutter que anota lo que le llega. err
// hace fallar cada llamada.
type cutterRecorder struct {
	mu               sync.Mutex
	memberLeft       []voice.MemberLeft
	userSuspended    []voice.UserSuspended
	channelsDeleted  []string
	serversDeleted   []string
	serversSuspended []voice.ServerSuspended
	permissions      []voice.PermissionsChanged
	muteChanged      []voice.MuteChanged
	err              error
	// order, si no es nil, anota cada llamada junto con las de
	// muteProjectionRecorder, para chequear el orden entre las dos.
	order *callOrder
}

// callOrder anota en qué orden llegan las llamadas de dos fakes.
type callOrder struct {
	mu    sync.Mutex
	calls []string
}

func (o *callOrder) add(call string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.calls = append(o.calls, call)
}

func (o *callOrder) snapshot() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.calls...)
}

// appliedMute es una llamada a ApplyMemberMute. mutedUntil nil es un unmuted.
type appliedMute struct {
	serverID   string
	userID     string
	mutedUntil *time.Time
	occurredAt time.Time
}

// muteProjectionRecorder es un bus.MuteProjection que anota lo que le llega.
// applied es lo que devuelve: false simula una marca de agua más nueva.
type muteProjectionRecorder struct {
	mu      sync.Mutex
	mutes   []appliedMute
	applied bool
	err     error
	order   *callOrder
}

func (p *muteProjectionRecorder) ApplyMemberMute(
	_ context.Context, serverID, userID string, mutedUntil *time.Time, occurredAt time.Time,
) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.order != nil {
		p.order.add("ApplyMemberMute")
	}
	p.mutes = append(p.mutes, appliedMute{serverID, userID, mutedUntil, occurredAt})
	return p.applied, p.err
}

func (c *cutterRecorder) OnMemberLeft(_ context.Context, e voice.MemberLeft) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.memberLeft = append(c.memberLeft, e)
	return c.err
}

func (c *cutterRecorder) OnServerDeleted(_ context.Context, serverID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.serversDeleted = append(c.serversDeleted, serverID)
	return c.err
}

func (c *cutterRecorder) OnServerSuspended(_ context.Context, e voice.ServerSuspended) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.serversSuspended = append(c.serversSuspended, e)
	return c.err
}

func (c *cutterRecorder) OnUserSuspended(_ context.Context, e voice.UserSuspended) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.userSuspended = append(c.userSuspended, e)
	return c.err
}

func (c *cutterRecorder) OnChannelDeleted(_ context.Context, channelID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.channelsDeleted = append(c.channelsDeleted, channelID)
	return c.err
}

func (c *cutterRecorder) OnMuteChanged(_ context.Context, e voice.MuteChanged) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.order != nil {
		c.order.add("OnMuteChanged")
	}
	c.muteChanged = append(c.muteChanged, e)
	return c.err
}

func (c *cutterRecorder) OnPermissionsChanged(_ context.Context, e voice.PermissionsChanged) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.permissions = append(c.permissions, e)
	return c.err
}

func (c *cutterRecorder) calls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.memberLeft) + len(c.userSuspended) + len(c.channelsDeleted) + len(c.serversDeleted) + len(c.serversSuspended) + len(c.permissions) + len(c.muteChanged)
}

func subscribedCutter(t *testing.T, memBus *pubsubtest.Bus) *cutterRecorder {
	t.Helper()
	cutter, _ := subscribedCutterWithProjection(t, memBus)
	return cutter
}

func subscribedCutterWithProjection(t *testing.T, memBus *pubsubtest.Bus) (*cutterRecorder, *muteProjectionRecorder) {
	t.Helper()
	order := &callOrder{}
	cutter := &cutterRecorder{order: order}
	proj := &muteProjectionRecorder{applied: true, order: order}
	require.NoError(t, bus.SubscribeVoiceAccess(context.Background(), memBus, testVoiceAccessQueue, cutter, proj, discardLogger))
	return cutter, proj
}

func identityEvent(t *testing.T, eventType string, data any) pubsub.Envelope {
	t.Helper()
	event, err := pubsub.NewEnvelope(eventType, "identity", data, pubsub.WithOccurredAt(occurredAt))
	require.NoError(t, err)
	return event
}

func reason(value string) *string {
	return &value
}

func TestVoiceAccessQueue_IsNamedAfterTheService(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "chat.voice-access", bus.VoiceAccessQueue("chat"))
}

func TestVoiceAccess_MemberLeft(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		reason         *string
		expectedReason domain.VoiceDisconnectReason
	}{
		{name: "sin reason", expectedReason: domain.VoiceDisconnectReasonLeftServer},
		{name: "se fue solo", reason: reason("left"), expectedReason: domain.VoiceDisconnectReasonLeftServer},
		{name: "lo expulsaron", reason: reason("kicked"), expectedReason: domain.VoiceDisconnectReasonKicked},
		{name: "lo banearon", reason: reason("banned"), expectedReason: domain.VoiceDisconnectReasonBanned},
		{name: "reason desconocido", reason: reason("muted"), expectedReason: domain.VoiceDisconnectReasonLeftServer},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			memBus := pubsubtest.New()
			cutter := subscribedCutter(t, memBus)

			require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberLeft, bus.MemberLeft{
				ServerID: strings.ToUpper(serverID), UserID: userID, Reason: tt.reason,
			})))

			assert.Equal(t, []voice.MemberLeft{{
				ServerID:   serverID,
				UserID:     userID,
				Reason:     tt.expectedReason,
				OccurredAt: occurredAt,
			}}, cutter.memberLeft)
			assert.Empty(t, memBus.DeadLettered())
		})
	}
}

func TestVoiceAccess_UserSuspended(t *testing.T) {
	t.Parallel()
	memBus := pubsubtest.New()
	cutter := subscribedCutter(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), identityEvent(t, bus.EventUserSuspended, bus.UserSuspended{
		UserID: userID, SuspendedBy: serverID,
	})))

	assert.Equal(t, []voice.UserSuspended{{UserID: userID, OccurredAt: occurredAt}}, cutter.userSuspended)
	assert.Empty(t, memBus.DeadLettered())
}

func TestVoiceAccess_ServerDeleted(t *testing.T) {
	t.Parallel()
	memBus := pubsubtest.New()
	cutter := subscribedCutter(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventServerDeleted, bus.ServerDeleted{ServerID: strings.ToUpper(serverID)})))

	assert.Equal(t, []string{serverID}, cutter.serversDeleted)
	assert.Empty(t, memBus.DeadLettered())
}

func TestVoiceAccess_ServerSuspended(t *testing.T) {
	t.Parallel()
	memBus := pubsubtest.New()
	cutter := subscribedCutter(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventServerSuspended,
		bus.ServerSuspended{ServerID: strings.ToUpper(serverID)})))

	assert.Equal(t, []voice.ServerSuspended{{ServerID: serverID, OccurredAt: occurredAt}}, cutter.serversSuspended)
	assert.Empty(t, memBus.DeadLettered())
}

func TestVoiceAccess_ChannelDeleted(t *testing.T) {
	t.Parallel()
	memBus := pubsubtest.New()
	cutter := subscribedCutter(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventChannelDeleted, bus.ChannelDeleted{ChannelID: channelID})))

	assert.Equal(t, []string{channelID}, cutter.channelsDeleted)
	assert.Empty(t, memBus.DeadLettered())
}

// Un silencio no corta la llamada: aplica el evento a la proyección y recién
// después le pide al servicio que reevalúe el permiso (N7), en ese orden.
func TestVoiceAccess_MuteEventsApplyToProjectionThenReevaluate(t *testing.T) {
	t.Parallel()

	until := occurredAt.Add(10 * time.Minute)
	tests := []struct {
		name          string
		eventType     string
		data          any
		expectedUntil *time.Time
	}{
		{
			name:      "muted",
			eventType: bus.EventMemberMuted,
			data: bus.MemberMuted{
				ServerID: strings.ToUpper(serverID), UserID: strings.ToUpper(userID), MutedUntil: until,
			},
			expectedUntil: &until,
		},
		{
			name:      "unmuted",
			eventType: bus.EventMemberUnmuted,
			data:      bus.MemberUnmuted{ServerID: serverID, UserID: userID},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			memBus := pubsubtest.New()
			cutter, proj := subscribedCutterWithProjection(t, memBus)

			require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, tt.eventType, tt.data)))

			assert.Equal(t, []appliedMute{{serverID, userID, tt.expectedUntil, occurredAt}}, proj.mutes)
			assert.Equal(t, []voice.MuteChanged{{ServerID: serverID, UserID: userID}}, cutter.muteChanged)
			assert.Equal(t, []string{"ApplyMemberMute", "OnMuteChanged"}, cutter.order.snapshot(),
				"primero se aplica el evento, después se relee la proyección")
			assert.Empty(t, cutter.memberLeft, "el silencio no corta la sesión")
			assert.Empty(t, memBus.DeadLettered())
		})
	}
}

// Que la marca de agua descarte el evento (la otra cola ya lo aplicó, o llegó
// uno más nuevo) no impide reevaluar: lo que se aplica sale de la proyección.
func TestVoiceAccess_MuteEventStillReevaluatesWhenTheProjectionDiscardsIt(t *testing.T) {
	t.Parallel()
	memBus := pubsubtest.New()
	cutter, proj := subscribedCutterWithProjection(t, memBus)
	proj.applied = false

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberUnmuted,
		bus.MemberUnmuted{ServerID: serverID, UserID: userID})))

	assert.Len(t, proj.mutes, 1)
	assert.Equal(t, []voice.MuteChanged{{ServerID: serverID, UserID: userID}}, cutter.muteChanged)
	assert.Empty(t, memBus.DeadLettered())
}

func TestVoiceAccess_MuteEventInvalidPayloadGoesToDeadLetter(t *testing.T) {
	t.Parallel()

	tests := map[string]pubsub.Envelope{
		"muted con userId que no es uuid": communityEvent(t, bus.EventMemberMuted,
			bus.MemberMuted{ServerID: serverID, UserID: "juan", MutedUntil: occurredAt}),
		"muted con serverId que no es uuid": communityEvent(t, bus.EventMemberMuted,
			bus.MemberMuted{ServerID: "srv", UserID: userID, MutedUntil: occurredAt}),
		"muted sin mutedUntil": communityEvent(t, bus.EventMemberMuted,
			bus.MemberMuted{ServerID: serverID, UserID: userID}),
		"unmuted con userId que no es uuid": communityEvent(t, bus.EventMemberUnmuted,
			bus.MemberUnmuted{ServerID: serverID, UserID: "juan"}),
	}
	for name, event := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			memBus := pubsubtest.New()
			memBus.MaxRetries = 3
			cutter, proj := subscribedCutterWithProjection(t, memBus)

			require.NoError(t, memBus.Publish(context.Background(), event))

			assert.Empty(t, proj.mutes, "un payload inválido no llega a la proyección")
			assert.Zero(t, cutter.calls())
			assert.Len(t, memBus.DeadLettered(), 1)
		})
	}
}

func TestVoiceAccess_MuteEventErrorsAreRetried(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		prepare        func(*cutterRecorder, *muteProjectionRecorder)
		expectedMutes  int
		expectedCutter int
	}{
		{
			name:           "falla la proyección: no se reevalúa y se reintenta",
			prepare:        func(_ *cutterRecorder, p *muteProjectionRecorder) { p.err = errCutterDown },
			expectedMutes:  3,
			expectedCutter: 0,
		},
		{
			name:           "falla LiveKit: se reintenta aplicando de nuevo",
			prepare:        func(c *cutterRecorder, _ *muteProjectionRecorder) { c.err = errCutterDown },
			expectedMutes:  3,
			expectedCutter: 3,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			memBus := pubsubtest.New()
			memBus.MaxRetries = 2
			cutter, proj := subscribedCutterWithProjection(t, memBus)
			tt.prepare(cutter, proj)

			require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberUnmuted,
				bus.MemberUnmuted{ServerID: serverID, UserID: userID})))

			assert.Len(t, proj.mutes, tt.expectedMutes)
			assert.Len(t, cutter.muteChanged, tt.expectedCutter)
			assert.Len(t, memBus.DeadLettered(), 1)
		})
	}
}

func TestVoiceAccess_IgnoresOtherEvents(t *testing.T) {
	t.Parallel()
	memBus := pubsubtest.New()
	cutter := subscribedCutter(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberJoined, bus.MemberChanged{ServerID: serverID, UserID: userID})))

	assert.Zero(t, cutter.calls())
}

func TestVoiceAccess_QueueIsShared(t *testing.T) {
	t.Parallel()
	memBus := pubsubtest.New()
	first := subscribedCutter(t, memBus)
	second := subscribedCutter(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventChannelDeleted, bus.ChannelDeleted{ChannelID: channelID})))

	assert.Equal(t, 1, first.calls()+second.calls(), "con la cola compartida, el corte lo hace una sola instancia")
}

func TestVoiceAccess_ServerDeletedUsesSharedQueue(t *testing.T) {
	t.Parallel()
	memBus := pubsubtest.New()
	first := subscribedCutter(t, memBus)
	second := subscribedCutter(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventServerDeleted, bus.ServerDeleted{ServerID: serverID})))

	assert.Equal(t, 1, first.calls()+second.calls(), "el corte de las salas lo hace una sola instancia")
}

func TestVoiceAccess_InvalidPayloadGoesToDeadLetterWithoutRetries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		event func(*testing.T) pubsub.Envelope
	}{
		{
			name: "userId que no es uuid",
			event: func(t *testing.T) pubsub.Envelope {
				return communityEvent(t, bus.EventMemberLeft, bus.MemberLeft{ServerID: serverID, UserID: "juan"})
			},
		},
		{
			name: "servidor borrado sin serverId",
			event: func(t *testing.T) pubsub.Envelope {
				return communityEvent(t, bus.EventServerDeleted, bus.ServerDeleted{})
			},
		},
		{
			name: "serverId de server.deleted que no es uuid",
			event: func(t *testing.T) pubsub.Envelope {
				return communityEvent(t, bus.EventServerDeleted, bus.ServerDeleted{ServerID: "no-es-uuid"})
			},
		},
		{
			name: "serverId faltante",
			event: func(t *testing.T) pubsub.Envelope {
				return communityEvent(t, bus.EventMemberLeft, bus.MemberLeft{UserID: userID})
			},
		},
		{
			name: "canal borrado sin channelId",
			event: func(t *testing.T) pubsub.Envelope {
				return communityEvent(t, bus.EventChannelDeleted, bus.ChannelDeleted{})
			},
		},
		{
			name: "permisos con serverId que no es uuid",
			event: func(t *testing.T) pubsub.Envelope {
				return communityEvent(t, bus.EventPermissionsChanged, bus.PermissionsChanged{ServerID: "srv", Members: []bus.MemberPermissions{{UserID: userID}}})
			},
		},
		{
			name: "permisos con un userId que no es uuid",
			event: func(t *testing.T) pubsub.Envelope {
				return communityEvent(t, bus.EventPermissionsChanged, bus.PermissionsChanged{
					ServerID: serverID, Members: []bus.MemberPermissions{{UserID: userID}, {UserID: "juan"}},
				})
			},
		},
		{
			name: "permisos con members que no es una lista",
			event: func(t *testing.T) pubsub.Envelope {
				return communityEvent(t, bus.EventPermissionsChanged, map[string]any{"serverId": serverID, "members": "todos"})
			},
		},
		{
			name: "suspensión con userId que no es string",
			event: func(t *testing.T) pubsub.Envelope {
				return identityEvent(t, bus.EventUserSuspended, map[string]any{"userId": 123})
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			memBus := pubsubtest.New()
			memBus.MaxRetries = 3
			cutter := subscribedCutter(t, memBus)

			require.NoError(t, memBus.Publish(context.Background(), tt.event(t)))

			assert.Zero(t, cutter.calls(), "un payload inválido no llega al servicio")
			assert.Len(t, memBus.DeadLettered(), 1)
		})
	}
}

func TestVoiceAccess_CutterErrorIsRetried(t *testing.T) {
	t.Parallel()
	memBus := pubsubtest.New()
	memBus.MaxRetries = 2
	cutter := subscribedCutter(t, memBus)
	cutter.err = errCutterDown

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventChannelDeleted, bus.ChannelDeleted{ChannelID: channelID})))

	assert.Equal(t, 3, cutter.calls(), "un error del servicio es transitorio: se reintenta")
	assert.Len(t, memBus.DeadLettered(), 1)
}

func TestVoiceAccess_PermissionsChanged(t *testing.T) {
	t.Parallel()

	const otherUserID = "b2c3d4e5-f6a7-4b8c-9d0e-1f2a3b4c5d6e"
	tests := []struct {
		name     string
		data     any
		expected voice.PermissionsChanged
	}{
		{
			name: "pasa todos los miembros con sus permisos (CA2 de SCRUM-51, Unirse a canal de voz de servidor)",
			data: bus.PermissionsChanged{
				ServerID: strings.ToUpper(serverID),
				Members: []bus.MemberPermissions{
					{UserID: strings.ToUpper(userID), Permissions: domain.PermissionViewChannel},
					{UserID: otherUserID, Permissions: domain.PermissionViewChannel | domain.PermissionConnect},
				},
			},
			expected: voice.PermissionsChanged{
				ServerID: serverID,
				Members: []voice.MemberPermissions{
					{UserID: userID, Permissions: domain.PermissionViewChannel},
					{UserID: otherUserID, Permissions: domain.PermissionViewChannel | domain.PermissionConnect},
				},
				OccurredAt: occurredAt,
			},
		},
		{
			name: "los overrides por canal no cambian lo que llega",
			data: bus.PermissionsChanged{
				ServerID: serverID,
				Members: []bus.MemberPermissions{{
					UserID:           userID,
					Permissions:      domain.PermissionViewChannel,
					ChannelOverrides: map[string]int64{channelID: domain.PermissionViewChannel | domain.PermissionConnect},
				}},
			},
			expected: voice.PermissionsChanged{
				ServerID:   serverID,
				Members:    []voice.MemberPermissions{{UserID: userID, Permissions: domain.PermissionViewChannel}},
				OccurredAt: occurredAt,
			},
		},
		{
			name:     "members vacío",
			data:     bus.PermissionsChanged{ServerID: serverID, Members: []bus.MemberPermissions{}},
			expected: voice.PermissionsChanged{ServerID: serverID, Members: []voice.MemberPermissions{}, OccurredAt: occurredAt},
		},
		{
			name:     "members ausente",
			data:     map[string]any{"serverId": serverID},
			expected: voice.PermissionsChanged{ServerID: serverID, Members: []voice.MemberPermissions{}, OccurredAt: occurredAt},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			memBus := pubsubtest.New()
			cutter := subscribedCutter(t, memBus)

			require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventPermissionsChanged, tt.data)))

			require.Len(t, cutter.permissions, 1)
			assert.Equal(t, tt.expected, cutter.permissions[0])
			assert.NotNil(t, cutter.permissions[0].Members)
			assert.Empty(t, memBus.DeadLettered())
		})
	}
}

func TestVoiceAccess_PermissionsCutterErrorIsRetried(t *testing.T) {
	t.Parallel()
	memBus := pubsubtest.New()
	memBus.MaxRetries = 2
	cutter := subscribedCutter(t, memBus)
	cutter.err = errCutterDown

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventPermissionsChanged, bus.PermissionsChanged{
		ServerID: serverID, Members: []bus.MemberPermissions{{UserID: userID}},
	})))

	assert.Equal(t, 3, cutter.calls(), "un error del servicio es transitorio: se reintenta")
	assert.Len(t, memBus.DeadLettered(), 1)
}
