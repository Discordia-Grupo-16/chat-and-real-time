package voice

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/access"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

func TestService_RefreshPublishPermission(t *testing.T) {
	t.Parallel()

	until := signedAt.Add(90*time.Second + 400*time.Millisecond)
	oneSecond := signedAt.Add(time.Second)
	tests := []struct {
		name          string
		prepare       func(*issueFixture)
		noLiveKit     bool
		channelID     string
		expected      domain.VoicePublishState
		expectedErr   error
		expectedCalls []PublishPermission
	}{
		{
			name:      "silenciado: no puede publicar y falta el techo de los segundos",
			prepare:   func(f *issueFixture) { f.withMute(until) },
			channelID: voiceChannelID,
			expected:  domain.VoicePublishState{CanPublish: false, MutedUntil: &until, RemainingSeconds: 91},
			expectedCalls: []PublishPermission{
				{RoomName: voiceChannelID, Identity: userID, CanPublish: false, MutedUntil: &until},
			},
		},
		{
			name:      "falta exactamente un segundo",
			prepare:   func(f *issueFixture) { f.withMute(oneSecond) },
			channelID: voiceChannelID,
			expected:  domain.VoicePublishState{CanPublish: false, MutedUntil: &oneSecond, RemainingSeconds: 1},
			expectedCalls: []PublishPermission{
				{RoomName: voiceChannelID, Identity: userID, CanPublish: false, MutedUntil: &oneSecond},
			},
		},
		{
			name:      "silencio vencido: puede publicar",
			prepare:   func(f *issueFixture) { f.withMute(signedAt.Add(-time.Second)) },
			channelID: voiceChannelID,
			expected:  domain.VoicePublishState{CanPublish: true},
			expectedCalls: []PublishPermission{
				{RoomName: voiceChannelID, Identity: userID, CanPublish: true},
			},
		},
		{
			name:      "sin silencio: puede publicar",
			channelID: voiceChannelID,
			expected:  domain.VoicePublishState{CanPublish: true},
			expectedCalls: []PublishPermission{
				{RoomName: voiceChannelID, Identity: userID, CanPublish: true},
			},
		},
		{
			name:        "voz deshabilitada",
			noLiveKit:   true,
			channelID:   voiceChannelID,
			expectedErr: domain.ErrVoiceUnavailable,
		},
		{
			name:        "canal inexistente",
			channelID:   "canal-inexistente",
			expectedErr: domain.ErrChannelNotFound,
		},
		{
			name:        "no miembro",
			prepare:     func(f *issueFixture) { f.projection.members = map[string]domain.MemberAccess{} },
			channelID:   voiceChannelID,
			expectedErr: access.ErrForbidden,
		},
		{
			name:        "servidor suspendido",
			prepare:     func(f *issueFixture) { f.projection.suspended = true },
			channelID:   voiceChannelID,
			expectedErr: access.ErrForbidden,
		},
		{
			name:        "canal de texto",
			channelID:   textChannelID,
			expectedErr: domain.ErrNotVoiceChannel,
		},
		{
			name:        "LiveKit caído",
			prepare:     func(f *issueFixture) { f.rooms.permErr = errLiveKitDown },
			channelID:   voiceChannelID,
			expectedErr: errLiveKitDown,
			expectedCalls: []PublishPermission{
				{RoomName: voiceChannelID, Identity: userID, CanPublish: true},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newIssueFixture()
			if tt.prepare != nil {
				tt.prepare(f)
			}

			state, err := f.service(!tt.noLiveKit).RefreshPublishPermission(context.Background(), userID, tt.channelID, correlationID)

			if tt.expectedErr != nil {
				require.ErrorIs(t, err, tt.expectedErr)
				assert.Equal(t, domain.VoicePublishState{}, state)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.expected, state)
			}
			require.Len(t, f.rooms.permissions, len(tt.expectedCalls))
			for i, call := range f.rooms.permissions {
				assert.Equal(t, tt.expectedCalls[i], call.permission)
				assert.True(t, call.hasDeadline, "la llamada a LiveKit lleva el timeout configurado")
			}
			assert.Empty(t, f.sessions.swapped, "pedir el permiso no registra una sesión nueva")
			assert.Empty(t, f.signer.calls)
		})
	}
}

func TestService_RefreshPublishPermissionEarlyThenExpired(t *testing.T) {
	t.Parallel()
	until := signedAt.Add(time.Minute)
	f := newIssueFixture()
	f.withMute(until)
	now := signedAt
	f.now = func() time.Time { return now }
	service := f.service(true)

	early, err := service.RefreshPublishPermission(context.Background(), userID, voiceChannelID, correlationID)
	require.NoError(t, err)
	assert.False(t, early.CanPublish, "el reloj del cliente no decide: antes de tiempo no publica")
	assert.Positive(t, early.RemainingSeconds)

	now = until
	expired, err := service.RefreshPublishPermission(context.Background(), userID, voiceChannelID, correlationID)
	require.NoError(t, err)
	assert.Equal(t, domain.VoicePublishState{CanPublish: true}, expired)
}

func TestService_OnMuteChanged(t *testing.T) {
	t.Parallel()

	until := signedAt.Add(time.Hour)
	event := MuteChanged{ServerID: serverID, UserID: userID}
	tests := []struct {
		name          string
		prepare       func(*issueFixture)
		noLiveKit     bool
		event         MuteChanged
		expectedErr   error
		expectedCalls []PublishPermission
	}{
		{
			name: "silenciado: quita el permiso en la sala de la sesión",
			prepare: func(f *issueFixture) {
				f.withMute(until)
				f.withPreviousSession(voiceChannelID)
			},
			event: event,
			expectedCalls: []PublishPermission{
				{RoomName: voiceChannelID, Identity: userID, CanPublish: false, MutedUntil: &until},
			},
		},
		{
			name:    "no silenciado: devuelve el permiso",
			prepare: func(f *issueFixture) { f.withPreviousSession(voiceChannelID) },
			event:   event,
			expectedCalls: []PublishPermission{
				{RoomName: voiceChannelID, Identity: userID, CanPublish: true},
			},
		},
		{
			name: "silencio vencido: devuelve el permiso en la sala de la sesión",
			prepare: func(f *issueFixture) {
				f.withMute(signedAt.Add(-time.Minute))
				f.withPreviousSession(otherVoiceID)
			},
			event: event,
			expectedCalls: []PublishPermission{
				{RoomName: otherVoiceID, Identity: userID, CanPublish: true},
			},
		},
		{
			name:  "sin sesión de voz no llama",
			event: event,
		},
		{
			name: "sesión en otro servidor no llama",
			prepare: func(f *issueFixture) {
				f.withMute(until)
				f.withPreviousSession(voiceChannelID)
			},
			event: MuteChanged{ServerID: "7a8b9c0d-1e2f-4a3b-8c4d-5e6f7a8b9c0d", UserID: userID},
		},
		{
			name:      "voz deshabilitada no llama",
			noLiveKit: true,
			prepare:   func(f *issueFixture) { f.withPreviousSession(voiceChannelID) },
			event:     event,
		},
		{
			name: "un error de LiveKit se devuelve para reintentar",
			prepare: func(f *issueFixture) {
				f.withMute(until)
				f.withPreviousSession(voiceChannelID)
				f.rooms.permErr = errLiveKitDown
			},
			event:       event,
			expectedErr: errLiveKitDown,
			expectedCalls: []PublishPermission{
				{RoomName: voiceChannelID, Identity: userID, CanPublish: false, MutedUntil: &until},
			},
		},
		{
			name:        "falla la lectura de la sesión",
			prepare:     func(f *issueFixture) { f.sessions.getErr = errStoreDown },
			event:       event,
			expectedErr: errStoreDown,
		},
		{
			name: "falla la lectura de la proyección",
			prepare: func(f *issueFixture) {
				f.withPreviousSession(voiceChannelID)
				f.projection.memberErr = errStoreDown
			},
			event:       event,
			expectedErr: errStoreDown,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newIssueFixture()
			if tt.prepare != nil {
				tt.prepare(f)
			}

			err := f.service(!tt.noLiveKit).OnMuteChanged(context.Background(), tt.event)

			if tt.expectedErr != nil {
				require.ErrorIs(t, err, tt.expectedErr)
			} else {
				require.NoError(t, err)
			}
			require.Len(t, f.rooms.permissions, len(tt.expectedCalls))
			for i, call := range f.rooms.permissions {
				assert.Equal(t, tt.expectedCalls[i], call.permission)
				assert.True(t, call.hasDeadline)
			}
			assert.Empty(t, f.rooms.evicts, "el silencio no corta la llamada")
		})
	}
}
