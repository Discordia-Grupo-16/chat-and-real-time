package access

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

const (
	channelID = "9f1c0b6e-2a4d-4c1e-9b7a-1d2e3f4a5b6c"
	serverID  = "0f4e1a2b-3c4d-4e5f-8a9b-0c1d2e3f4a5b"
	userID    = "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
)

var errMongoDown = errors.New("mongo down")

// fakeProjection es una Projection en memoria. channelErr y memberErr
// simulan una falla de lectura.
type fakeProjection struct {
	channels   map[string]domain.Channel
	members    map[string]domain.MemberAccess // serverID + "/" + userID
	channelErr error
	memberErr  error
	suspended  bool
	suspendErr error
	// memberReads cuenta las lecturas de la membresía.
	memberReads int
}

func (f *fakeProjection) Channel(_ context.Context, id string) (domain.Channel, error) {
	if f.channelErr != nil {
		return domain.Channel{}, f.channelErr
	}
	c, ok := f.channels[id]
	if !ok {
		return domain.Channel{}, domain.ErrChannelNotFound
	}
	return c, nil
}

func (f *fakeProjection) MemberAccess(_ context.Context, server, user string) (domain.MemberAccess, error) {
	f.memberReads++
	if f.memberErr != nil {
		return domain.MemberAccess{}, f.memberErr
	}
	return f.members[server+"/"+user], nil
}

func (f *fakeProjection) IsServerSuspended(context.Context, string) (bool, error) {
	return f.suspended, f.suspendErr
}

func newProjection() *fakeProjection {
	return &fakeProjection{
		channels: map[string]domain.Channel{
			channelID: {ID: channelID, ServerID: serverID, Name: "general", Type: "voice"},
		},
		members: map[string]domain.MemberAccess{
			serverID + "/" + userID: {Active: true, Permissions: domain.PermissionViewChannel},
		},
	}
}

func TestAuthorizeChannel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		prepare         func(*fakeProjection)
		channelID       string
		userID          string
		required        int64
		expectedChannel domain.Channel
		expectedErr     error
	}{
		{
			name:            "miembro obtiene el canal",
			channelID:       channelID,
			userID:          userID,
			expectedChannel: domain.Channel{ID: channelID, ServerID: serverID, Name: "general", Type: "voice"},
		},
		{
			name:            "miembro con el permiso pedido obtiene el canal",
			channelID:       channelID,
			userID:          userID,
			required:        domain.PermissionViewChannel,
			expectedChannel: domain.Channel{ID: channelID, ServerID: serverID, Name: "general", Type: "voice"},
		},
		{
			name:        "miembro sin el permiso pedido",
			channelID:   channelID,
			userID:      userID,
			required:    domain.PermissionSendMessages,
			expectedErr: ErrForbidden,
		},
		{
			name: "ex miembro con permisos",
			prepare: func(p *fakeProjection) {
				p.members[serverID+"/"+userID] = domain.MemberAccess{Permissions: domain.PermissionViewChannel}
			},
			channelID:   channelID,
			userID:      userID,
			expectedErr: ErrForbidden,
		},
		{
			name:        "canal inexistente",
			channelID:   "otro-canal",
			userID:      userID,
			expectedErr: domain.ErrChannelNotFound,
		},
		{
			name:        "no miembro",
			channelID:   channelID,
			userID:      "otro-usuario",
			expectedErr: ErrForbidden,
		},
		{
			name:        "canal inexistente gana sobre no miembro",
			prepare:     func(p *fakeProjection) { p.members = map[string]domain.MemberAccess{} },
			channelID:   "otro-canal",
			userID:      userID,
			expectedErr: domain.ErrChannelNotFound,
		},
		{
			name:        "falla la lectura del canal",
			prepare:     func(p *fakeProjection) { p.channelErr = errMongoDown },
			channelID:   channelID,
			userID:      userID,
			expectedErr: errMongoDown,
		},
		{
			name:        "falla la lectura de la membresía",
			prepare:     func(p *fakeProjection) { p.memberErr = errMongoDown },
			channelID:   channelID,
			userID:      userID,
			expectedErr: errMongoDown,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p := newProjection()
			if tt.prepare != nil {
				tt.prepare(p)
			}

			channel, err := AuthorizeChannel(context.Background(), p, tt.channelID, tt.userID, tt.required)

			if tt.expectedErr != nil {
				require.ErrorIs(t, err, tt.expectedErr)
				assert.Equal(t, domain.Channel{}, channel)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.expectedChannel, channel)
		})
	}
}

// AuthorizeChannelMember devuelve la membresía que leyó (SCRUM-71), para que el
// envío y la edición vean el silencio sin una segunda lectura.
func TestAuthorizeChannelMember_ReturnsTheMembershipWithASingleRead(t *testing.T) {
	until := time.Date(2026, 11, 22, 13, 0, 0, 0, time.UTC)
	p := newProjection()
	p.members[serverID+"/"+userID] = domain.MemberAccess{
		Active: true, Permissions: domain.PermissionViewChannel, MutedUntil: &until,
	}

	channel, member, err := AuthorizeChannelMember(context.Background(), p, channelID, userID, domain.PermissionViewChannel)

	require.NoError(t, err)
	assert.Equal(t, channelID, channel.ID)
	assert.True(t, member.Active)
	require.NotNil(t, member.MutedUntil)
	assert.True(t, until.Equal(*member.MutedUntil))
	assert.Equal(t, 1, p.memberReads, "canal y membresía se leen una sola vez")
}

func TestAuthorizeChannelMember_WhenForbidden_ReturnsAZeroMembership(t *testing.T) {
	p := newProjection()

	_, member, err := AuthorizeChannelMember(context.Background(), p, channelID, userID, domain.PermissionSendMessages)

	require.ErrorIs(t, err, ErrForbidden)
	assert.Equal(t, domain.MemberAccess{}, member)
}

// Un silenciado sigue siendo autorizado: el silencio no lo decide el acceso
// sino quien llama, con IsMuted.
func TestAuthorizeChannel_MutedMember_IsStillAuthorized(t *testing.T) {
	until := time.Now().Add(time.Hour)
	p := newProjection()
	p.members[serverID+"/"+userID] = domain.MemberAccess{
		Active: true, Permissions: domain.PermissionViewChannel, MutedUntil: &until,
	}

	channel, err := AuthorizeChannel(context.Background(), p, channelID, userID, domain.PermissionViewChannel)

	require.NoError(t, err)
	assert.Equal(t, channelID, channel.ID)
}
