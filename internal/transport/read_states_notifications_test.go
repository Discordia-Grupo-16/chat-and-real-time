package transport_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

// countingSettings es un memNotifStore que cuenta cuántas veces le piden la
// lista: el GET de no leídos tiene que pedirla una sola vez, no una por canal.
type countingSettings struct {
	*memNotifStore
	mu    sync.Mutex
	lists int
}

func (c *countingSettings) ListByUser(ctx context.Context, userID string) ([]domain.NotificationSetting, error) {
	c.mu.Lock()
	c.lists++
	c.mu.Unlock()
	return c.memNotifStore.ListByUser(ctx, userID)
}

func (c *countingSettings) listCalls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lists
}

// newSettingsFixture es newReadFixture con las preferencias cableadas, como en
// main.go. testChannelID y secondChannel son de testServerID.
func newSettingsFixture(t *testing.T, msgs ...domain.Message) (*readFixture, *countingSettings) {
	t.Helper()
	f := newReadFixture(t, msgs...)
	settings := &countingSettings{memNotifStore: &memNotifStore{byID: map[string]domain.NotificationSetting{}}}
	h := transport.NewReadStates(f.projection, f.messages, f.states, f.publisher, discardLogger(),
		transport.WithNotificationSettings(settings))
	f.handler = h
	mux := http.NewServeMux()
	mux.HandleFunc("GET /users/me/unread", h.Unread)
	mux.HandleFunc("PUT /channels/{channelId}/read", h.MarkRead)
	mux.HandleFunc("PUT /users/me/read-all", h.MarkAllRead)
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f, settings
}

func (c *countingSettings) save(user string, scope domain.NotificationScope, scopeID, serverID string, level *domain.NotificationLevel, muted bool) {
	c.byID[notifKey(user, scope, scopeID)] = domain.NotificationSetting{
		UserID: user, ScopeType: scope, ScopeID: scopeID, ServerID: serverID, Level: level, Muted: muted,
	}
}

func twoUnreadChannels() []domain.Message {
	return []domain.Message{
		mentionMessage(1, testChannelID, otherUserID, mentionsUser(testUserID)),
		mentionMessage(2, secondChannel, otherUserID, domain.NoMentions()),
	}
}

func TestUnread_NotificationLevel_IsMentionsWithoutTheOption(t *testing.T) {
	f := newReadFixture(t, twoUnreadChannels()...)

	got := f.unread(t, testUserID)

	assert.Equal(t, "mentions", got[testChannelID].NotificationLevel, "without the option the preferences are off")
	assert.Equal(t, "mentions", got[secondChannel].NotificationLevel)
}

func TestUnread_NotificationLevel_IsMentionsWhenTheUserSavedNothing(t *testing.T) {
	f, _ := newSettingsFixture(t, twoUnreadChannels()...)

	got := f.unread(t, testUserID)

	assert.Equal(t, "mentions", got[testChannelID].NotificationLevel)
	assert.Equal(t, "mentions", got[secondChannel].NotificationLevel)
}

// CA1 de SCRUM-78: la preferencia reemplaza el comportamiento por defecto.
func TestUnread_NotificationLevel_AChannelSettingReplacesTheDefault(t *testing.T) {
	f, settings := newSettingsFixture(t, twoUnreadChannels()...)
	settings.save(testUserID, domain.ScopeChannel, testChannelID, testServerID, notifLevel(domain.NotificationAll), false)

	got := f.unread(t, testUserID)

	assert.Equal(t, "all", got[testChannelID].NotificationLevel)
	assert.Equal(t, "mentions", got[secondChannel].NotificationLevel, "the other channel keeps the default")
}

func TestUnread_NotificationLevel_AServerSettingAppliesToItsChannels(t *testing.T) {
	f, settings := newSettingsFixture(t, twoUnreadChannels()...)
	settings.save(testUserID, domain.ScopeServer, testServerID, testServerID, notifLevel(domain.NotificationAll), false)

	got := f.unread(t, testUserID)

	assert.Equal(t, "all", got[testChannelID].NotificationLevel)
	assert.Equal(t, "all", got[secondChannel].NotificationLevel)
}

// CA2 de SCRUM-78: gana la configuración más específica.
func TestUnread_NotificationLevel_TheChannelWinsOverTheServer(t *testing.T) {
	f, settings := newSettingsFixture(t, twoUnreadChannels()...)
	settings.save(testUserID, domain.ScopeServer, testServerID, testServerID, notifLevel(domain.NotificationNone), false)
	settings.save(testUserID, domain.ScopeChannel, testChannelID, testServerID, notifLevel(domain.NotificationAll), false)

	got := f.unread(t, testUserID)

	assert.Equal(t, "all", got[testChannelID].NotificationLevel, "the channel's own setting wins")
	assert.Equal(t, "none", got[secondChannel].NotificationLevel, "the other channel inherits the server's")
}

// CA1 de SCRUM-77: silenciar no marca nada como leído, solo deja de destacar.
func TestUnread_NotificationLevel_AMutedChannelStaysUnreadWithItsRealMentions(t *testing.T) {
	f, settings := newSettingsFixture(t, twoUnreadChannels()...)
	settings.save(testUserID, domain.ScopeChannel, testChannelID, testServerID, notifLevel(domain.NotificationAll), true)

	got := f.unread(t, testUserID)

	muted := got[testChannelID]
	assert.Equal(t, "none", muted.NotificationLevel)
	assert.True(t, muted.Unread, "muting must not mark the channel as read")
	assert.Equal(t, 1, muted.MentionCount, "nor hide the real mention count")
	assert.Equal(t, "mentions", got[secondChannel].NotificationLevel, "muting a channel leaves the others alone")
}

// CA2 de SCRUM-77: silenciar el servidor apaga todos sus canales, aunque alguno
// tenga un nivel propio.
func TestUnread_NotificationLevel_AMutedServerSilencesEveryChannel(t *testing.T) {
	f, settings := newSettingsFixture(t, twoUnreadChannels()...)
	settings.save(testUserID, domain.ScopeServer, testServerID, testServerID, nil, true)
	settings.save(testUserID, domain.ScopeChannel, testChannelID, testServerID, notifLevel(domain.NotificationAll), false)

	got := f.unread(t, testUserID)

	for _, id := range []string{testChannelID, secondChannel} {
		assert.Equal(t, "none", got[id].NotificationLevel, "channel %s: the server mute beats a channel's own level", id)
		assert.True(t, got[id].Unread, "channel %s must still count as unread", id)
	}
	assert.Equal(t, 1, got[testChannelID].MentionCount)
}

// CA3 de SCRUM-77: reactivar devuelve el nivel que el usuario había elegido.
func TestUnread_NotificationLevel_UnmutingGivesTheChosenLevelBack(t *testing.T) {
	f, settings := newSettingsFixture(t, twoUnreadChannels()...)
	settings.save(testUserID, domain.ScopeServer, testServerID, testServerID, notifLevel(domain.NotificationAll), true)
	require.Equal(t, "none", f.unread(t, testUserID)[testChannelID].NotificationLevel)

	settings.save(testUserID, domain.ScopeServer, testServerID, testServerID, notifLevel(domain.NotificationAll), false)

	assert.Equal(t, "all", f.unread(t, testUserID)[testChannelID].NotificationLevel)
}

func TestUnread_NotificationLevel_AnotherUsersSettingsDoNotApply(t *testing.T) {
	f, settings := newSettingsFixture(t, twoUnreadChannels()...)
	settings.save(otherUserID, domain.ScopeServer, testServerID, testServerID, notifLevel(domain.NotificationNone), true)

	got := f.unread(t, testUserID)

	assert.Equal(t, "mentions", got[testChannelID].NotificationLevel)
}

func TestUnread_NotificationLevel_AsksForTheSettingsOnceNotPerChannel(t *testing.T) {
	f, settings := newSettingsFixture(t, twoUnreadChannels()...)

	_ = f.unread(t, testUserID)

	assert.Equal(t, 1, settings.listCalls(), "one query per request, however many channels there are")
}

func TestUnread_NotificationLevel_WithoutChannelsItDoesNotAsk(t *testing.T) {
	f, settings := newSettingsFixture(t)

	got := f.unread(t, testUserID)

	assert.Empty(t, got)
	assert.Zero(t, settings.listCalls())
}

func TestUnread_NotificationLevel_AStoreFailureIsA500(t *testing.T) {
	f, settings := newSettingsFixture(t, twoUnreadChannels()...)
	settings.err = errors.New("mongo down")

	resp, body := f.do(t, http.MethodGet, "/users/me/unread", testUserID, "")

	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	assert.NotContains(t, string(body), "mongo down", "the cause goes to the logs, not to the body")
}

// "Marcar todo" no devuelve niveles, así que no tiene por qué leer las
// preferencias: serían una consulta de más en cada PUT.
func TestMarkAllRead_DoesNotReadTheNotificationSettings(t *testing.T) {
	f, settings := newSettingsFixture(t, twoUnreadChannels()...)

	resp, raw := f.do(t, http.MethodPut, "/users/me/read-all", testUserID, "")

	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
	assert.Zero(t, settings.listCalls())
}

func notifLevel(l domain.NotificationLevel) *domain.NotificationLevel { return &l }
