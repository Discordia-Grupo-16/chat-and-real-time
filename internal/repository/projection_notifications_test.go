package repository_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
)

// forgetFixture son la proyección y el store de ajustes sobre la misma base,
// que es como están en producción: la proyección borra lo que el store guarda.
type forgetFixture struct {
	projection *repository.ProjectionStore
	settings   *repository.NotificationSettingStore
}

func newForgetFixture(t *testing.T) *forgetFixture {
	t.Helper()
	client, cfg := connectForTest(t)
	db := client.Database(fmt.Sprintf("%s_test_%d", cfg.MongoDB, time.Now().UnixNano()))
	t.Cleanup(func() { _ = db.Drop(context.Background()) })
	return &forgetFixture{
		projection: repository.NewProjectionStore(db),
		settings:   repository.NewNotificationSettingStore(db),
	}
}

func (f *forgetFixture) saveServer(t *testing.T, userID, serverID string) {
	t.Helper()
	_, _, err := f.settings.Put(context.Background(), domain.NotificationSetting{
		UserID: userID, ScopeType: domain.ScopeServer, ScopeID: serverID, ServerID: serverID,
		Level: levelPtr(domain.NotificationAll), UpdatedAt: t1,
	})
	require.NoError(t, err)
}

func (f *forgetFixture) saveChannel(t *testing.T, userID, channelID, serverID string) {
	t.Helper()
	_, _, err := f.settings.Put(context.Background(), channelSetting(userID, channelID, serverID, nil, true, t1))
	require.NoError(t, err)
}

// scopes devuelve los ajustes que le quedan a userID, como "server:<id>" y
// "channel:<id>".
func (f *forgetFixture) scopes(t *testing.T, userID string) []string {
	t.Helper()
	saved, err := f.settings.ListByUser(context.Background(), userID)
	require.NoError(t, err)
	out := make([]string, len(saved))
	for i, s := range saved {
		out[i] = string(s.ScopeType) + ":" + s.ScopeID
	}
	return out
}

func TestForgetMemberNotificationSettings_DeletesTheServerAndItsChannels(t *testing.T) {
	f := newForgetFixture(t)
	user, other := uuid.NewString(), uuid.NewString()
	server, otherServer := uuid.NewString(), uuid.NewString()
	channel, otherChannel := uuid.NewString(), uuid.NewString()
	f.saveServer(t, user, server)
	f.saveChannel(t, user, channel, server)
	f.saveServer(t, user, otherServer)
	f.saveChannel(t, user, otherChannel, otherServer)
	f.saveServer(t, other, server)
	_, err := f.projection.ApplyMembership(context.Background(), membership(server, user, domain.MembershipLeft), t1)
	require.NoError(t, err)

	require.NoError(t, f.projection.ForgetMemberNotificationSettings(context.Background(), server, user))

	assert.ElementsMatch(t, []string{"server:" + otherServer, "channel:" + otherChannel}, f.scopes(t, user),
		"only the left server's settings go: the other server's stay")
	assert.Equal(t, []string{"server:" + server}, f.scopes(t, other), "another user's settings must not be touched")
}

// Un member.left que llega después de un member.joined más nuevo: el usuario ya
// volvió y lo que guardó al volver se queda.
func TestForgetMemberNotificationSettings_KeepsEverythingIfTheUserCameBack(t *testing.T) {
	f := newForgetFixture(t)
	user, server, channel := uuid.NewString(), uuid.NewString(), uuid.NewString()
	f.saveServer(t, user, server)
	f.saveChannel(t, user, channel, server)
	_, err := f.projection.ApplyMembership(context.Background(), membership(server, user, domain.MembershipActive), t2)
	require.NoError(t, err)

	require.NoError(t, f.projection.ForgetMemberNotificationSettings(context.Background(), server, user))

	assert.Len(t, f.scopes(t, user), 2, "an active member must keep what they saved")
}

func TestForgetMemberNotificationSettings_DeletesWhenThereIsNoMembershipAtAll(t *testing.T) {
	f := newForgetFixture(t)
	user, server := uuid.NewString(), uuid.NewString()
	f.saveServer(t, user, server)

	require.NoError(t, f.projection.ForgetMemberNotificationSettings(context.Background(), server, user))

	assert.Empty(t, f.scopes(t, user), "without an active membership the settings have nothing to apply to")
}

func TestForgetMemberNotificationSettings_WithNothingSavedIsNotAnError(t *testing.T) {
	f := newForgetFixture(t)

	err := f.projection.ForgetMemberNotificationSettings(context.Background(), uuid.NewString(), uuid.NewString())

	assert.NoError(t, err)
}

func TestForgetServerNotificationSettings_DeletesEveryUsersAndNothingElse(t *testing.T) {
	f := newForgetFixture(t)
	a, b := uuid.NewString(), uuid.NewString()
	server, otherServer := uuid.NewString(), uuid.NewString()
	channel, otherChannel := uuid.NewString(), uuid.NewString()
	f.saveServer(t, a, server)
	f.saveChannel(t, a, channel, server)
	f.saveChannel(t, b, channel, server)
	f.saveServer(t, b, otherServer)
	f.saveChannel(t, b, otherChannel, otherServer)

	require.NoError(t, f.projection.ForgetServerNotificationSettings(context.Background(), server))

	assert.Empty(t, f.scopes(t, a), "every setting of the deleted server goes, whoever saved it")
	assert.ElementsMatch(t, []string{"server:" + otherServer, "channel:" + otherChannel}, f.scopes(t, b))
}

func TestForgetChannelNotificationSettings_DeletesOnlyThatChannelOfEveryUser(t *testing.T) {
	f := newForgetFixture(t)
	a, b := uuid.NewString(), uuid.NewString()
	server := uuid.NewString()
	channel, otherChannel := uuid.NewString(), uuid.NewString()
	f.saveServer(t, a, server)
	f.saveChannel(t, a, channel, server)
	f.saveChannel(t, a, otherChannel, server)
	f.saveChannel(t, b, channel, server)

	require.NoError(t, f.projection.ForgetChannelNotificationSettings(context.Background(), channel))

	assert.ElementsMatch(t, []string{"server:" + server, "channel:" + otherChannel}, f.scopes(t, a),
		"the server's setting and the other channels' must stay")
	assert.Empty(t, f.scopes(t, b))
}
