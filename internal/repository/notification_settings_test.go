package repository_test

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
)

// notificationStoreForTest arma un NotificationSettingStore sobre una base
// propia del test, con los índices de producción, y la borra al terminar.
func notificationStoreForTest(t *testing.T) *repository.NotificationSettingStore {
	t.Helper()

	client, cfg := connectForTest(t)
	db := client.Database(fmt.Sprintf("%s_test_%d", cfg.MongoDB, time.Now().UnixNano()))
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
	})
	require.NoError(t, repository.EnsureIndexes(context.Background(), db, repository.IndexSpecs{
		repository.NotificationSettingsCollection: repository.NotificationSettingsIndexes(),
	}))
	return repository.NewNotificationSettingStore(db)
}

func levelPtr(l domain.NotificationLevel) *domain.NotificationLevel { return &l }

func channelSetting(userID, channelID, serverID string, level *domain.NotificationLevel, muted bool, at time.Time) domain.NotificationSetting {
	return domain.NotificationSetting{
		UserID: userID, ScopeType: domain.ScopeChannel, ScopeID: channelID, ServerID: serverID,
		Level: level, Muted: muted, UpdatedAt: at,
	}
}

func TestNotificationSettingStore_Put_CreatesTheSetting(t *testing.T) {
	store := notificationStoreForTest(t)
	user, channel, server := uuid.NewString(), uuid.NewString(), uuid.NewString()
	want := channelSetting(user, channel, server, levelPtr(domain.NotificationAll), false, t1)

	got, changed, err := store.Put(context.Background(), want)

	require.NoError(t, err)
	assert.True(t, changed, "got = unchanged, want changed: there was nothing saved")
	assert.Equal(t, want, got)

	saved, err := store.ListByUser(context.Background(), user)
	require.NoError(t, err)
	assert.Equal(t, []domain.NotificationSetting{want}, saved)
}

func TestNotificationSettingStore_Put_TheSameSettingTwiceChangesNothing(t *testing.T) {
	store := notificationStoreForTest(t)
	user, channel, server := uuid.NewString(), uuid.NewString(), uuid.NewString()
	first := channelSetting(user, channel, server, levelPtr(domain.NotificationNone), true, t1)
	_, changed, err := store.Put(context.Background(), first)
	require.NoError(t, err)
	require.True(t, changed)

	again := channelSetting(user, channel, server, levelPtr(domain.NotificationNone), true, t1.Add(time.Hour))
	got, changed, err := store.Put(context.Background(), again)

	require.NoError(t, err)
	assert.False(t, changed, "got = changed, want unchanged: nothing differs, so nothing may be published")
	assert.Equal(t, first, got, "the returned setting must be the saved one, with its original updatedAt")
}

func TestNotificationSettingStore_Put_AChangeInEitherFieldCounts(t *testing.T) {
	tests := []struct {
		name  string
		level *domain.NotificationLevel
		muted bool
	}{
		{"only muted", levelPtr(domain.NotificationAll), true},
		{"only level", levelPtr(domain.NotificationNone), false},
		{"level back to inherit", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := notificationStoreForTest(t)
			user, channel, server := uuid.NewString(), uuid.NewString(), uuid.NewString()
			_, _, err := store.Put(context.Background(), channelSetting(user, channel, server, levelPtr(domain.NotificationAll), false, t1))
			require.NoError(t, err)

			want := channelSetting(user, channel, server, tt.level, tt.muted, t1.Add(time.Minute))
			got, changed, err := store.Put(context.Background(), want)

			require.NoError(t, err)
			assert.True(t, changed, "got = unchanged, want changed")
			assert.Equal(t, want, got)
			saved, err := store.ListByUser(context.Background(), user)
			require.NoError(t, err)
			assert.Equal(t, []domain.NotificationSetting{want}, saved)
		})
	}
}

func TestNotificationSettingStore_Put_AnInheritingLevelIsStoredAsNull(t *testing.T) {
	store := notificationStoreForTest(t)
	user, channel, server := uuid.NewString(), uuid.NewString(), uuid.NewString()
	want := channelSetting(user, channel, server, nil, true, t1)

	_, changed, err := store.Put(context.Background(), want)
	require.NoError(t, err)
	require.True(t, changed)

	// El mismo ajuste con level nil no es un cambio: null es un valor guardado,
	// no la ausencia de documento.
	_, changed, err = store.Put(context.Background(), channelSetting(user, channel, server, nil, true, t1.Add(time.Hour)))
	require.NoError(t, err)
	assert.False(t, changed, "got = changed, want unchanged: null level compared equal to null level")

	saved, err := store.ListByUser(context.Background(), user)
	require.NoError(t, err)
	require.Len(t, saved, 1)
	assert.Nil(t, saved[0].Level, "an inheriting level must read back as nil")
}

func TestNotificationSettingStore_Put_TruncatesToMilliseconds(t *testing.T) {
	store := notificationStoreForTest(t)
	user := uuid.NewString()
	want := channelSetting(user, uuid.NewString(), uuid.NewString(), nil, true, t1.Add(123456789*time.Nanosecond))

	got, _, err := store.Put(context.Background(), want)
	require.NoError(t, err)

	saved, err := store.ListByUser(context.Background(), user)
	require.NoError(t, err)
	require.Len(t, saved, 1)
	assert.Equal(t, saved[0], got, "what Put returns must equal what ListByUser reads back")
}

func TestNotificationSettingStore_KeepsServerAndChannelScopesApart(t *testing.T) {
	store := notificationStoreForTest(t)
	user, server := uuid.NewString(), uuid.NewString()
	serverSetting := domain.NotificationSetting{
		UserID: user, ScopeType: domain.ScopeServer, ScopeID: server, ServerID: server,
		Level: levelPtr(domain.NotificationAll), UpdatedAt: t1,
	}
	channel := channelSetting(user, uuid.NewString(), server, nil, true, t1)

	for _, s := range []domain.NotificationSetting{serverSetting, channel} {
		_, changed, err := store.Put(context.Background(), s)
		require.NoError(t, err)
		require.True(t, changed)
	}

	saved, err := store.ListByUser(context.Background(), user)
	require.NoError(t, err)
	sort.Slice(saved, func(i, j int) bool { return saved[i].ScopeType < saved[j].ScopeType })
	assert.Equal(t, []domain.NotificationSetting{channel, serverSetting}, saved)
}

func TestNotificationSettingStore_ListByUser_OnlyReturnsThatUsers(t *testing.T) {
	store := notificationStoreForTest(t)
	a, b, server := uuid.NewString(), uuid.NewString(), uuid.NewString()
	mine := channelSetting(a, uuid.NewString(), server, levelPtr(domain.NotificationAll), false, t1)
	_, _, err := store.Put(context.Background(), mine)
	require.NoError(t, err)
	_, _, err = store.Put(context.Background(), channelSetting(b, uuid.NewString(), server, nil, true, t1))
	require.NoError(t, err)

	saved, err := store.ListByUser(context.Background(), a)

	require.NoError(t, err)
	assert.Equal(t, []domain.NotificationSetting{mine}, saved)
}

func TestNotificationSettingStore_ListByUser_IsEmptyWithoutSettings(t *testing.T) {
	store := notificationStoreForTest(t)

	saved, err := store.ListByUser(context.Background(), uuid.NewString())

	require.NoError(t, err)
	assert.Empty(t, saved)
}

func TestNotificationSettingStore_Delete_ReturnsWhatWasSaved(t *testing.T) {
	store := notificationStoreForTest(t)
	user, channel, server := uuid.NewString(), uuid.NewString(), uuid.NewString()
	saved := channelSetting(user, channel, server, levelPtr(domain.NotificationNone), true, t1)
	_, _, err := store.Put(context.Background(), saved)
	require.NoError(t, err)

	got, deleted, err := store.Delete(context.Background(), user, domain.ScopeChannel, channel)

	require.NoError(t, err)
	assert.True(t, deleted)
	assert.Equal(t, saved, got, "the server id of the deleted setting is what the relay event needs")
	left, err := store.ListByUser(context.Background(), user)
	require.NoError(t, err)
	assert.Empty(t, left)
}

func TestNotificationSettingStore_Delete_WithNothingSavedIsNotAnError(t *testing.T) {
	store := notificationStoreForTest(t)

	_, deleted, err := store.Delete(context.Background(), uuid.NewString(), domain.ScopeServer, uuid.NewString())

	require.NoError(t, err)
	assert.False(t, deleted, "got = deleted, want not deleted: there was nothing to delete, so nothing may be published")
}

func TestNotificationSettingStore_Delete_OnlyTouchesThatScope(t *testing.T) {
	store := notificationStoreForTest(t)
	user, server := uuid.NewString(), uuid.NewString()
	channel := channelSetting(user, uuid.NewString(), server, nil, true, t1)
	serverSetting := domain.NotificationSetting{
		UserID: user, ScopeType: domain.ScopeServer, ScopeID: server, ServerID: server, Muted: true, UpdatedAt: t1,
	}
	for _, s := range []domain.NotificationSetting{channel, serverSetting} {
		_, _, err := store.Put(context.Background(), s)
		require.NoError(t, err)
	}

	_, deleted, err := store.Delete(context.Background(), user, domain.ScopeChannel, channel.ScopeID)
	require.NoError(t, err)
	require.True(t, deleted)

	left, err := store.ListByUser(context.Background(), user)
	require.NoError(t, err)
	assert.Equal(t, []domain.NotificationSetting{serverSetting}, left)
}
