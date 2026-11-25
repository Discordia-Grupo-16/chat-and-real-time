package voice

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/access"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

const (
	userID         = "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
	serverID       = "0f4e1a2b-3c4d-4e5f-8a9b-0c1d2e3f4a5b"
	voiceChannelID = "9f1c0b6e-2a4d-4c1e-9b7a-1d2e3f4a5b6c"
	otherVoiceID   = "7d2e3f4a-5b6c-4d7e-8f9a-0b1c2d3e4f5a"
	textChannelID  = "3c4d5e6f-7a8b-4c9d-8e0f-1a2b3c4d5e6f"
	correlationID  = "5e6f7a8b-9c0d-4e1f-8a2b-3c4d5e6f7a8b"
	apiTimeout     = 3 * time.Second

	// voicePermissions son los bits que pide unirse a la voz.
	voicePermissions = domain.PermissionViewChannel | domain.PermissionConnect
	// allPermissions es como llega un administrador: community expande todos los bits.
	allPermissions int64 = 1<<9 - 1
)

var (
	signedAt       = time.Date(2026, 10, 12, 12, 0, 0, 0, time.UTC)
	errStoreDown   = errors.New("store down")
	errSignerDown  = errors.New("signer down")
	errLiveKitDown = errors.New("livekit down")
)

// issueFixture agrupa los fakes de un caso de TestService_IssueToken.
type issueFixture struct {
	projection *fakeProjection
	sessions   *fakeSessions
	signer     *fakeSigner
	rooms      *fakeRooms
	roster     *fakeRoster
	publisher  *fakeParticipantsPublisher
	logs       *bytes.Buffer
	now        func() time.Time // reloj del servicio; nil usa signedAt
}

func newIssueFixture() *issueFixture {
	return &issueFixture{
		projection: &fakeProjection{
			channels: map[string]domain.Channel{
				voiceChannelID: {ID: voiceChannelID, ServerID: serverID, Name: "general", Type: domain.ChannelTypeVoice},
				otherVoiceID:   {ID: otherVoiceID, ServerID: serverID, Name: "juegos", Type: domain.ChannelTypeVoice},
				textChannelID:  {ID: textChannelID, ServerID: serverID, Name: "anuncios", Type: "text"},
			},
			members: map[string]domain.MemberAccess{
				serverID + "/" + userID: {Active: true, Permissions: voicePermissions},
			},
		},
		sessions:  newFakeSessions(),
		signer:    &fakeSigner{},
		rooms:     &fakeRooms{},
		roster:    &fakeRoster{},
		publisher: &fakeParticipantsPublisher{},
		logs:      &bytes.Buffer{},
	}
}

func (f *issueFixture) service(withLiveKit bool) *Service {
	now := f.now
	if now == nil {
		now = func() time.Time { return signedAt }
	}
	opts := []Option{
		WithClock(now),
		WithLogger(slog.New(slog.NewJSONHandler(f.logs, nil))),
		WithRoster(f.roster),
	}
	if withLiveKit {
		opts = append(opts, WithLiveKit(f.signer, f.rooms, apiTimeout))
	}
	service := New(f.projection, f.sessions, opts...)
	service.SetPublisher(f.publisher)
	return service
}

// logRecords devuelve las líneas de log, decodificadas.
func (f *issueFixture) logRecords(t *testing.T) []map[string]any {
	t.Helper()
	records := []map[string]any{}
	for _, line := range strings.Split(strings.TrimSpace(f.logs.String()), "\n") {
		if line == "" {
			continue
		}
		record := map[string]any{}
		require.NoError(t, json.Unmarshal([]byte(line), &record))
		records = append(records, record)
	}
	return records
}

// withMember cambia la membresía del usuario en el servidor.
func (f *issueFixture) withMember(active bool, permissions int64) {
	f.projection.members[serverID+"/"+userID] = domain.MemberAccess{Active: active, Permissions: permissions}
}

// withMute silencia al usuario hasta until (SCRUM-71).
func (f *issueFixture) withMute(until time.Time) {
	f.projection.members[serverID+"/"+userID] = domain.MemberAccess{
		Active: true, Permissions: voicePermissions, MutedUntil: &until,
	}
}

// withPreviousSession registra una sala anterior del usuario.
func (f *issueFixture) withPreviousSession(channelID string) {
	f.sessions.byUser[userID] = domain.VoiceSession{
		UserID:    userID,
		ChannelID: channelID,
		ServerID:  serverID,
		JoinedAt:  signedAt.Add(-time.Hour),
	}
}

func TestService_IssueToken(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		prepare     func(*issueFixture)
		noLiveKit   bool
		channelID   string
		expectedErr error
		verify      func(*testing.T, *issueFixture, domain.VoiceToken)
	}{
		{
			name:        "voz deshabilitada",
			noLiveKit:   true,
			channelID:   voiceChannelID,
			expectedErr: domain.ErrVoiceUnavailable,
			verify: func(t *testing.T, f *issueFixture, _ domain.VoiceToken) {
				assert.Empty(t, f.sessions.swapped)
			},
		},
		{
			name:        "canal inexistente",
			channelID:   "canal-inexistente",
			expectedErr: domain.ErrChannelNotFound,
		},
		{
			name: "no miembro",
			prepare: func(f *issueFixture) {
				f.projection.members = map[string]domain.MemberAccess{}
				f.withPreviousSession(otherVoiceID)
			},
			channelID:   voiceChannelID,
			expectedErr: access.ErrForbidden,
			verify: func(t *testing.T, f *issueFixture, _ domain.VoiceToken) {
				assert.Empty(t, f.sessions.swapped)
				assert.Empty(t, f.rooms.evicts)
				assert.Empty(t, f.signer.calls)
			},
		},
		{
			name:        "miembro sin connect (CA2 de SCRUM-51, Unirse a canal de voz de servidor)",
			prepare:     func(f *issueFixture) { f.withMember(true, domain.PermissionViewChannel) },
			channelID:   voiceChannelID,
			expectedErr: access.ErrForbidden,
			verify: func(t *testing.T, f *issueFixture, _ domain.VoiceToken) {
				assert.Empty(t, f.sessions.swapped)
				assert.Empty(t, f.rooms.evicts)
				assert.Empty(t, f.signer.calls)
			},
		},
		{
			name: "servidor suspendido",
			prepare: func(f *issueFixture) {
				f.withMember(true, voicePermissions)
				f.projection.suspended = true
			},
			channelID:   voiceChannelID,
			expectedErr: access.ErrForbidden,
			verify: func(t *testing.T, f *issueFixture, _ domain.VoiceToken) {
				assert.Empty(t, f.sessions.swapped)
				assert.Empty(t, f.rooms.evicts)
				assert.Empty(t, f.signer.calls)
			},
		},
		{
			name:        "miembro sin view_channel",
			prepare:     func(f *issueFixture) { f.withMember(true, domain.PermissionConnect) },
			channelID:   voiceChannelID,
			expectedErr: access.ErrForbidden,
			verify: func(t *testing.T, f *issueFixture, _ domain.VoiceToken) {
				assert.Empty(t, f.sessions.swapped)
				assert.Empty(t, f.rooms.evicts)
				assert.Empty(t, f.signer.calls)
			},
		},
		{
			name:      "miembro con view_channel y connect",
			prepare:   func(f *issueFixture) { f.withMember(true, voicePermissions) },
			channelID: voiceChannelID,
			verify: func(t *testing.T, _ *issueFixture, token domain.VoiceToken) {
				assert.Equal(t, voiceChannelID, token.RoomName)
			},
		},
		{
			name:      "administrador con todos los bits",
			prepare:   func(f *issueFixture) { f.withMember(true, allPermissions) },
			channelID: voiceChannelID,
			verify: func(t *testing.T, _ *issueFixture, token domain.VoiceToken) {
				assert.Equal(t, voiceChannelID, token.RoomName)
			},
		},
		{
			name:        "miembro inactivo con todos los bits",
			prepare:     func(f *issueFixture) { f.withMember(false, allPermissions) },
			channelID:   voiceChannelID,
			expectedErr: access.ErrForbidden,
			verify: func(t *testing.T, f *issueFixture, _ domain.VoiceToken) {
				assert.Empty(t, f.sessions.swapped)
				assert.Empty(t, f.rooms.evicts)
				assert.Empty(t, f.signer.calls)
			},
		},
		{
			name:        "canal inexistente con un usuario sin bits da 404 antes que 403",
			prepare:     func(f *issueFixture) { f.withMember(true, 0) },
			channelID:   "canal-inexistente",
			expectedErr: domain.ErrChannelNotFound,
		},
		{
			name:        "canal de texto con un miembro sin connect da 403 antes que 422",
			prepare:     func(f *issueFixture) { f.withMember(true, domain.PermissionViewChannel) },
			channelID:   textChannelID,
			expectedErr: access.ErrForbidden,
		},
		{
			name: "rechazado por permisos sigue en su llamada anterior (CA2 de SCRUM-51, Unirse a canal de voz de servidor)",
			prepare: func(f *issueFixture) {
				f.withMember(true, domain.PermissionViewChannel)
				f.withPreviousSession(otherVoiceID)
			},
			channelID:   voiceChannelID,
			expectedErr: access.ErrForbidden,
			verify: func(t *testing.T, f *issueFixture, _ domain.VoiceToken) {
				assert.Empty(t, f.rooms.evicts)
				assert.Equal(t, otherVoiceID, f.sessions.byUser[userID].ChannelID)
			},
		},
		{
			name:        "canal de texto",
			channelID:   textChannelID,
			expectedErr: domain.ErrNotVoiceChannel,
			verify: func(t *testing.T, f *issueFixture, _ domain.VoiceToken) {
				assert.Empty(t, f.sessions.swapped)
			},
		},
		{
			name:      "sin sala anterior",
			channelID: voiceChannelID,
			verify: func(t *testing.T, f *issueFixture, token domain.VoiceToken) {
				assert.Equal(t, "token-"+userID+"-"+voiceChannelID, token.Token)
				assert.Equal(t, voiceChannelID, token.RoomName)
				assert.Equal(t, []domain.VoiceSession{{
					UserID:    userID,
					ChannelID: voiceChannelID,
					ServerID:  serverID,
					JoinedAt:  signedAt,
				}}, f.sessions.swapped)
				assert.Equal(t, []signCall{{userID: userID, roomName: voiceChannelID, canPublish: true}}, f.signer.calls)
				assert.Empty(t, f.rooms.evicts)
			},
		},
		{
			name:      "silenciado: entra pero el token no deja publicar (SCRUM-71)",
			prepare:   func(f *issueFixture) { f.withMute(signedAt.Add(time.Hour)) },
			channelID: voiceChannelID,
			verify: func(t *testing.T, f *issueFixture, token domain.VoiceToken) {
				assert.Equal(t, voiceChannelID, token.RoomName)
				assert.Equal(t, []signCall{{userID: userID, roomName: voiceChannelID, canPublish: false}}, f.signer.calls)
				assert.Len(t, f.sessions.swapped, 1, "un silenciado entra a la llamada")
			},
		},
		{
			name:      "silencio vencido: el token deja publicar",
			prepare:   func(f *issueFixture) { f.withMute(signedAt.Add(-time.Second)) },
			channelID: voiceChannelID,
			verify: func(t *testing.T, f *issueFixture, _ domain.VoiceToken) {
				assert.Equal(t, []signCall{{userID: userID, roomName: voiceChannelID, canPublish: true}}, f.signer.calls)
			},
		},
		{
			name:      "silencio que vence en este instante: el token deja publicar",
			prepare:   func(f *issueFixture) { f.withMute(signedAt) },
			channelID: voiceChannelID,
			verify: func(t *testing.T, f *issueFixture, _ domain.VoiceToken) {
				assert.Equal(t, []signCall{{userID: userID, roomName: voiceChannelID, canPublish: true}}, f.signer.calls)
			},
		},
		{
			name:      "misma sala anterior",
			prepare:   func(f *issueFixture) { f.withPreviousSession(voiceChannelID) },
			channelID: voiceChannelID,
			verify: func(t *testing.T, f *issueFixture, token domain.VoiceToken) {
				assert.Equal(t, voiceChannelID, token.RoomName)
				assert.Empty(t, f.rooms.evicts)
			},
		},
		{
			name:      "otra sala anterior",
			prepare:   func(f *issueFixture) { f.withPreviousSession(otherVoiceID) },
			channelID: voiceChannelID,
			verify: func(t *testing.T, f *issueFixture, token domain.VoiceToken) {
				assert.Equal(t, voiceChannelID, token.RoomName)
				require.Len(t, f.rooms.evicts, 1)
				assert.Equal(t, Eviction{
					RoomName:     otherVoiceID,
					Identity:     userID,
					Reason:       domain.VoiceDisconnectReasonOtherDevice,
					RevokeBefore: signedAt.Add(-time.Second),
				}, f.rooms.evicts[0].eviction)
			},
		},
		{
			name: "la expulsión falla y el token sale igual",
			prepare: func(f *issueFixture) {
				f.withPreviousSession(otherVoiceID)
				f.rooms.evictErr = errLiveKitDown
			},
			channelID: voiceChannelID,
			verify: func(t *testing.T, f *issueFixture, token domain.VoiceToken) {
				assert.Equal(t, voiceChannelID, token.RoomName)
				assert.Len(t, f.rooms.evicts, 1)
			},
		},
		{
			name: "la expulsión fallida se registra con el correlationId",
			prepare: func(f *issueFixture) {
				f.withPreviousSession(otherVoiceID)
				f.rooms.evictErr = errLiveKitDown
			},
			channelID: voiceChannelID,
			verify: func(t *testing.T, f *issueFixture, _ domain.VoiceToken) {
				records := f.logRecords(t)
				require.Len(t, records, 1)
				assert.Equal(t, "WARN", records[0]["level"])
				assert.Equal(t, correlationID, records[0]["correlationId"])
				assert.Equal(t, userID, records[0]["userId"])
				assert.Equal(t, otherVoiceID, records[0]["channelId"])
			},
		},
		{
			name:      "la expulsión recibe el timeout configurado",
			prepare:   func(f *issueFixture) { f.withPreviousSession(otherVoiceID) },
			channelID: voiceChannelID,
			verify: func(t *testing.T, f *issueFixture, _ domain.VoiceToken) {
				require.Len(t, f.rooms.evicts, 1)
				call := f.rooms.evicts[0]
				require.True(t, call.hasDeadline)
				assert.WithinDuration(t, time.Now().Add(apiTimeout), call.deadline, time.Second)
			},
		},
		{
			name:        "falla el registro de la sesión",
			prepare:     func(f *issueFixture) { f.sessions.swapErr = errStoreDown },
			channelID:   voiceChannelID,
			expectedErr: errStoreDown,
			verify: func(t *testing.T, f *issueFixture, _ domain.VoiceToken) {
				assert.Empty(t, f.signer.calls)
			},
		},
		{
			name:        "falla la firma",
			prepare:     func(f *issueFixture) { f.signer.err = errSignerDown },
			channelID:   voiceChannelID,
			expectedErr: errSignerDown,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newIssueFixture()
			if tt.prepare != nil {
				tt.prepare(f)
			}

			token, err := f.service(!tt.noLiveKit).IssueToken(context.Background(), userID, tt.channelID, correlationID)

			if tt.expectedErr != nil {
				require.ErrorIs(t, err, tt.expectedErr)
				assert.Equal(t, domain.VoiceToken{}, token)
			} else {
				require.NoError(t, err)
			}
			if tt.verify != nil {
				tt.verify(t, f, token)
			}
		})
	}
}

// cutFixture arma un Service con LiveKit y una sesión de voz del usuario en
// voiceChannelID, registrada en joinedAt.
func newCutFixture(joinedAt time.Time) *issueFixture {
	f := newIssueFixture()
	f.sessions.byUser[userID] = domain.VoiceSession{
		UserID:    userID,
		ChannelID: voiceChannelID,
		ServerID:  serverID,
		JoinedAt:  joinedAt,
	}
	return f
}

func TestService_OnMemberLeft(t *testing.T) {
	t.Parallel()

	occurredAt := signedAt.Add(-time.Minute)
	before := occurredAt.Add(-time.Hour)
	tests := []struct {
		name          string
		joinedAt      time.Time
		noSession     bool
		event         MemberLeft
		evictErr      error
		expectedErr   error
		expectEvicted bool
	}{
		{
			name:          "se fue solo",
			joinedAt:      before,
			event:         MemberLeft{ServerID: serverID, UserID: userID, Reason: domain.VoiceDisconnectReasonLeftServer, OccurredAt: occurredAt},
			expectEvicted: true,
		},
		{
			name:          "lo expulsaron",
			joinedAt:      before,
			event:         MemberLeft{ServerID: serverID, UserID: userID, Reason: domain.VoiceDisconnectReasonKicked, OccurredAt: occurredAt},
			expectEvicted: true,
		},
		{
			name:          "lo banearon",
			joinedAt:      before,
			event:         MemberLeft{ServerID: serverID, UserID: userID, Reason: domain.VoiceDisconnectReasonBanned, OccurredAt: occurredAt},
			expectEvicted: true,
		},
		{
			name:     "sesión de otro servidor",
			joinedAt: before,
			event:    MemberLeft{ServerID: "otro-servidor", UserID: userID, Reason: domain.VoiceDisconnectReasonLeftServer, OccurredAt: occurredAt},
		},
		{
			name:     "sesión posterior al evento",
			joinedAt: occurredAt.Add(time.Second),
			event:    MemberLeft{ServerID: serverID, UserID: userID, Reason: domain.VoiceDisconnectReasonLeftServer, OccurredAt: occurredAt},
		},
		{
			name:      "sin sesión",
			noSession: true,
			event:     MemberLeft{ServerID: serverID, UserID: userID, Reason: domain.VoiceDisconnectReasonLeftServer, OccurredAt: occurredAt},
		},
		{
			name:          "livekit falla y se devuelve el error para reintentar",
			joinedAt:      before,
			event:         MemberLeft{ServerID: serverID, UserID: userID, Reason: domain.VoiceDisconnectReasonLeftServer, OccurredAt: occurredAt},
			evictErr:      errLiveKitDown,
			expectedErr:   errLiveKitDown,
			expectEvicted: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newCutFixture(tt.joinedAt)
			if tt.noSession {
				delete(f.sessions.byUser, userID)
			}
			f.rooms.evictErr = tt.evictErr

			err := f.service(true).OnMemberLeft(context.Background(), tt.event)

			if tt.expectedErr != nil {
				require.ErrorIs(t, err, tt.expectedErr)
			} else {
				require.NoError(t, err)
			}
			if !tt.expectEvicted {
				assert.Empty(t, f.rooms.evicts)
				assert.Empty(t, f.sessions.deleted)
				return
			}
			require.Len(t, f.rooms.evicts, 1)
			assert.Equal(t, Eviction{
				RoomName:     voiceChannelID,
				Identity:     userID,
				Reason:       tt.event.Reason,
				RevokeBefore: signedAt,
			}, f.rooms.evicts[0].eviction, "la revocación usa el reloj del servicio, no el occurredAt")
			assert.True(t, f.rooms.evicts[0].hasDeadline)
			if tt.expectedErr != nil {
				assert.Empty(t, f.sessions.deleted, "si livekit falla, la sesión queda para el reintento")
				return
			}
			require.Len(t, f.sessions.deleted, 1)
			assert.Equal(t, voiceChannelID, f.sessions.deleted[0].ChannelID)
		})
	}
}

func TestService_OnMemberLeftIsIdempotent(t *testing.T) {
	t.Parallel()
	f := newCutFixture(signedAt.Add(-time.Hour))
	service := f.service(true)
	event := MemberLeft{ServerID: serverID, UserID: userID, Reason: domain.VoiceDisconnectReasonLeftServer, OccurredAt: signedAt}

	require.NoError(t, service.OnMemberLeft(context.Background(), event))
	require.NoError(t, service.OnMemberLeft(context.Background(), event))

	assert.Len(t, f.rooms.evicts, 1)
}

func TestService_OnChannelDeleted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		deleteErr   error
		rosterErr   error
		expectedErr error
	}{
		{name: "borra la sala, el roster y las sesiones"},
		{name: "livekit falla y se devuelve el error para reintentar", deleteErr: errLiveKitDown, expectedErr: errLiveKitDown},
		{name: "el roster falla y se devuelve el error para reintentar", rosterErr: errStoreDown, expectedErr: errStoreDown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newCutFixture(signedAt.Add(-time.Hour))
			f.rooms.deleteErr = tt.deleteErr
			f.roster.deleteErr = tt.rosterErr

			err := f.service(true).OnChannelDeleted(context.Background(), voiceChannelID)

			assert.Equal(t, []string{voiceChannelID}, f.rooms.deleted)
			if tt.deleteErr != nil {
				assert.Empty(t, f.roster.deleted, "si livekit falla, el roster queda para el reintento")
			} else {
				assert.Equal(t, []string{voiceChannelID}, f.roster.deleted)
			}
			if tt.expectedErr != nil {
				require.ErrorIs(t, err, tt.expectedErr)
				assert.Empty(t, f.sessions.channels)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []string{voiceChannelID}, f.sessions.channels)
			assert.NotContains(t, f.sessions.byUser, userID)
		})
	}
}

func TestService_OnServerDeleted(t *testing.T) {
	t.Parallel()

	f := newCutFixture(signedAt.Add(-time.Hour))
	otherUserID := "b2c3d4e5-f6a7-4b8c-9d0e-1f2a3b4c5d6e"
	f.sessions.byUser[otherUserID] = domain.VoiceSession{
		UserID: otherUserID, ChannelID: voiceChannelID, ServerID: serverID, JoinedAt: signedAt.Add(-2 * time.Hour),
	}
	otherServerUserID := "c3d4e5f6-a7b8-4c9d-0e1f-2a3b4c5d6e7f"
	f.sessions.byUser[otherServerUserID] = domain.VoiceSession{
		UserID: otherServerUserID, ChannelID: otherVoiceID, ServerID: "different-server", JoinedAt: signedAt.Add(-time.Hour),
	}

	err := f.service(true).OnServerDeleted(context.Background(), serverID)

	require.NoError(t, err)
	assert.Equal(t, []string{voiceChannelID}, f.rooms.deleted, "se elimina la sala una sola vez aunque tenga varios participantes")
	assert.Len(t, f.sessions.deleted, 2)
	assert.NotContains(t, f.sessions.byUser, userID)
	assert.NotContains(t, f.sessions.byUser, otherUserID)
	assert.Contains(t, f.sessions.byUser, otherServerUserID)
}

func TestService_OnServerDeleted_RoomFailureIsRetried(t *testing.T) {
	t.Parallel()

	f := newCutFixture(signedAt.Add(-time.Hour))
	f.rooms.deleteErr = errLiveKitDown
	service := f.service(true)

	err := service.OnServerDeleted(context.Background(), serverID)

	require.ErrorIs(t, err, errLiveKitDown)
	assert.Contains(t, f.sessions.byUser, userID, "la sesión queda para que el retry pueda volver a encontrar la sala")
	assert.Empty(t, f.sessions.deleted)
}

func TestService_OnServerSuspended_EvictsOnlyExistingSessionsWithoutDeletingRooms(t *testing.T) {
	t.Parallel()

	occurredAt := signedAt
	f := newCutFixture(occurredAt.Add(-time.Hour))
	otherUserID := "b2c3d4e5-f6a7-4b8c-9d0e-1f2a3b4c5d6e"
	f.sessions.byUser[otherUserID] = domain.VoiceSession{
		UserID: otherUserID, ChannelID: voiceChannelID, ServerID: serverID, JoinedAt: occurredAt.Add(time.Hour),
	}
	service := f.service(true)

	err := service.OnServerSuspended(context.Background(), ServerSuspended{ServerID: serverID, OccurredAt: occurredAt})

	require.NoError(t, err)
	require.Len(t, f.rooms.evicts, 1)
	assert.Equal(t, userID, f.rooms.evicts[0].eviction.Identity)
	assert.Equal(t, domain.VoiceDisconnectReasonSuspended, f.rooms.evicts[0].eviction.Reason)
	assert.Empty(t, f.rooms.deleted, "suspender el servidor no borra salas")
	assert.Len(t, f.sessions.deleted, 1)
	assert.NotContains(t, f.sessions.byUser, userID)
	assert.Contains(t, f.sessions.byUser, otherUserID, "no se corta una sesión posterior al evento")
}

func TestService_OnServerSuspended_EvictionFailureIsRetried(t *testing.T) {
	t.Parallel()

	f := newCutFixture(signedAt.Add(-time.Hour))
	f.rooms.evictErr = errLiveKitDown

	err := f.service(true).OnServerSuspended(context.Background(), ServerSuspended{ServerID: serverID, OccurredAt: signedAt})

	require.ErrorIs(t, err, errLiveKitDown)
	assert.Contains(t, f.sessions.byUser, userID)
	assert.Empty(t, f.sessions.deleted)
	assert.Empty(t, f.rooms.deleted)
}

func TestService_OnUserSuspended(t *testing.T) {
	t.Parallel()

	occurredAt := signedAt.Add(-time.Minute)
	tests := []struct {
		name          string
		joinedAt      time.Time
		expectEvicted bool
	}{
		{name: "sesión anterior a la suspensión", joinedAt: occurredAt.Add(-time.Hour), expectEvicted: true},
		{name: "sesión posterior a la suspensión", joinedAt: occurredAt.Add(time.Second)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newCutFixture(tt.joinedAt)

			err := f.service(true).OnUserSuspended(context.Background(), UserSuspended{UserID: userID, OccurredAt: occurredAt})

			require.NoError(t, err)
			if !tt.expectEvicted {
				assert.Empty(t, f.rooms.evicts)
				return
			}
			require.Len(t, f.rooms.evicts, 1)
			assert.Equal(t, Eviction{
				RoomName:     voiceChannelID,
				Identity:     userID,
				Reason:       domain.VoiceDisconnectReasonSuspended,
				RevokeBefore: signedAt,
			}, f.rooms.evicts[0].eviction)
			assert.Len(t, f.sessions.deleted, 1)
		})
	}
}

func TestService_OnPermissionsChanged(t *testing.T) {
	t.Parallel()

	const otherUserID = "b2c3d4e5-f6a7-4b8c-9d0e-1f2a3b4c5d6e"
	occurredAt := signedAt.Add(-time.Minute)
	before := occurredAt.Add(-time.Hour)
	member := func(id string, permissions int64) MemberPermissions {
		return MemberPermissions{UserID: id, Permissions: permissions}
	}
	tests := []struct {
		name          string
		joinedAt      time.Time
		noSession     bool
		serverID      string
		members       []MemberPermissions
		evictErr      error
		expectedErr   error
		expectEvicted bool
	}{
		{
			name:          "sin connect se corta (CA2 de SCRUM-51, Unirse a canal de voz de servidor)",
			joinedAt:      before,
			members:       []MemberPermissions{member(userID, domain.PermissionViewChannel)},
			expectEvicted: true,
		},
		{
			name:          "sin view_channel se corta",
			joinedAt:      before,
			members:       []MemberPermissions{member(userID, domain.PermissionConnect|domain.PermissionSendMessages)},
			expectEvicted: true,
		},
		{
			name:     "con los dos bits no se corta",
			joinedAt: before,
			members:  []MemberPermissions{member(userID, voicePermissions)},
		},
		{
			name:     "sesión de otro servidor",
			joinedAt: before,
			serverID: "otro-servidor",
			members:  []MemberPermissions{member(userID, 0)},
		},
		{
			name:     "sesión posterior al evento",
			joinedAt: occurredAt.Add(time.Second),
			members:  []MemberPermissions{member(userID, 0)},
		},
		{
			name:      "sin sesión",
			noSession: true,
			members:   []MemberPermissions{member(userID, 0)},
		},
		{
			name:          "de varios miembros solo se corta al que perdió un bit",
			joinedAt:      before,
			members:       []MemberPermissions{member(otherUserID, voicePermissions), member(userID, domain.PermissionViewChannel)},
			expectEvicted: true,
		},
		{
			name:          "livekit falla y se devuelve el error para reintentar",
			joinedAt:      before,
			members:       []MemberPermissions{member(userID, 0)},
			evictErr:      errLiveKitDown,
			expectedErr:   errLiveKitDown,
			expectEvicted: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newCutFixture(tt.joinedAt)
			if tt.noSession {
				delete(f.sessions.byUser, userID)
			}
			f.rooms.evictErr = tt.evictErr
			eventServerID := serverID
			if tt.serverID != "" {
				eventServerID = tt.serverID
			}

			err := f.service(true).OnPermissionsChanged(context.Background(), PermissionsChanged{
				ServerID:   eventServerID,
				Members:    tt.members,
				OccurredAt: occurredAt,
			})

			if tt.expectedErr != nil {
				require.ErrorIs(t, err, tt.expectedErr)
			} else {
				require.NoError(t, err)
			}
			if !tt.expectEvicted {
				assert.Empty(t, f.rooms.evicts)
				assert.Empty(t, f.sessions.deleted)
				return
			}
			require.Len(t, f.rooms.evicts, 1)
			assert.Equal(t, Eviction{
				RoomName:     voiceChannelID,
				Identity:     userID,
				Reason:       domain.VoiceDisconnectReasonPermissionsRevoked,
				RevokeBefore: signedAt,
			}, f.rooms.evicts[0].eviction)
			if tt.expectedErr != nil {
				assert.Empty(t, f.sessions.deleted, "si livekit falla, la sesión queda para el reintento")
				return
			}
			assert.Len(t, f.sessions.deleted, 1)
		})
	}
}

func TestService_OnPermissionsChangedIsIdempotent(t *testing.T) {
	t.Parallel()
	f := newCutFixture(signedAt.Add(-time.Hour))
	service := f.service(true)
	event := PermissionsChanged{
		ServerID:   serverID,
		Members:    []MemberPermissions{{UserID: userID, Permissions: domain.PermissionViewChannel}},
		OccurredAt: signedAt,
	}

	require.NoError(t, service.OnPermissionsChanged(context.Background(), event))
	require.NoError(t, service.OnPermissionsChanged(context.Background(), event))

	assert.Len(t, f.rooms.evicts, 1)
}

func TestService_OnPermissionsChangedWithoutVoice(t *testing.T) {
	t.Parallel()
	f := newCutFixture(signedAt.Add(-time.Hour))

	err := f.service(false).OnPermissionsChanged(context.Background(), PermissionsChanged{
		ServerID:   serverID,
		Members:    []MemberPermissions{{UserID: userID}},
		OccurredAt: signedAt,
	})

	require.NoError(t, err)
	assert.Empty(t, f.rooms.evicts)
	assert.Contains(t, f.sessions.byUser, userID)
}
