package bus_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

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
	mu              sync.Mutex
	memberLeft      []voice.MemberLeft
	userSuspended   []voice.UserSuspended
	channelsDeleted []string
	err             error
}

func (c *cutterRecorder) OnMemberLeft(_ context.Context, e voice.MemberLeft) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.memberLeft = append(c.memberLeft, e)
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

func (c *cutterRecorder) OnPermissionsChanged(_ context.Context, _ voice.PermissionsChanged) error {
	return nil
}

func (c *cutterRecorder) calls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.memberLeft) + len(c.userSuspended) + len(c.channelsDeleted)
}

func subscribedCutter(t *testing.T, memBus *pubsubtest.Bus) *cutterRecorder {
	t.Helper()
	cutter := &cutterRecorder{}
	require.NoError(t, bus.SubscribeVoiceAccess(context.Background(), memBus, testVoiceAccessQueue, cutter, discardLogger))
	return cutter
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

func TestVoiceAccess_ChannelDeleted(t *testing.T) {
	t.Parallel()
	memBus := pubsubtest.New()
	cutter := subscribedCutter(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventChannelDeleted, bus.ChannelDeleted{ChannelID: channelID})))

	assert.Equal(t, []string{channelID}, cutter.channelsDeleted)
	assert.Empty(t, memBus.DeadLettered())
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
