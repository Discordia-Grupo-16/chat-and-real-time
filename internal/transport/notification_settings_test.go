package transport_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

const (
	notifBase           = "/users/me/notification-settings"
	notifLeftServerID   = "0b9a3f57-2a71-4c1e-8f2a-7c1d4b2e9c77"
	notifLeftChannelID  = "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a77"
	notifSecretCauseMsg = "mongo exploded: connection string with a secret"
)

// memNotifProjection es la proyección de memberOfTestChannel más lo que piden los
// endpoints de preferencias: la membresía por servidor y la lista de servidores.
type memNotifProjection struct {
	*memAuth
	servers   []string
	memberErr error
}

func (p *memNotifProjection) IsActiveMember(_ context.Context, serverID, userID string) (bool, error) {
	if p.memberErr != nil {
		return false, p.memberErr
	}
	return p.members[serverID+":"+userID], nil
}

func (p *memNotifProjection) MemberServers(context.Context, string) ([]string, error) {
	if p.memberErr != nil {
		return nil, p.memberErr
	}
	return p.servers, nil
}

// memNotifStore tiene la misma semántica que repository.NotificationSettingStore:
// un Put igual a lo guardado no cambia nada y devuelve lo guardado.
type memNotifStore struct {
	mu   sync.Mutex
	byID map[string]domain.NotificationSetting
	err  error
}

func notifKey(userID string, scope domain.NotificationScope, scopeID string) string {
	return userID + ":" + string(scope) + ":" + scopeID
}

func sameLevel(a, b *domain.NotificationLevel) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func (s *memNotifStore) Put(_ context.Context, in domain.NotificationSetting) (domain.NotificationSetting, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return domain.NotificationSetting{}, false, s.err
	}
	key := notifKey(in.UserID, in.ScopeType, in.ScopeID)
	if cur, ok := s.byID[key]; ok && sameLevel(cur.Level, in.Level) && cur.Muted == in.Muted {
		return cur, false, nil
	}
	s.byID[key] = in
	return in, true, nil
}

func (s *memNotifStore) Delete(_ context.Context, userID string, scope domain.NotificationScope, scopeID string) (domain.NotificationSetting, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return domain.NotificationSetting{}, false, s.err
	}
	key := notifKey(userID, scope, scopeID)
	cur, ok := s.byID[key]
	delete(s.byID, key)
	return cur, ok, nil
}

func (s *memNotifStore) ListByUser(_ context.Context, userID string) ([]domain.NotificationSetting, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	var out []domain.NotificationSetting
	for _, v := range s.byID {
		if v.UserID == userID {
			out = append(out, v)
		}
	}
	return out, nil
}

type notifPublisherSpy struct {
	mu            sync.Mutex
	updates       []bus.NotificationSettingsUpdated
	correlationID string
	ctxErr        error
	err           error
}

func (p *notifPublisherSpy) PublishNotificationSettingsUpdated(ctx context.Context, update bus.NotificationSettingsUpdated, correlationID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.updates = append(p.updates, update)
	p.correlationID = correlationID
	p.ctxErr = ctx.Err()
	return p.err
}

func (p *notifPublisherSpy) published() []bus.NotificationSettingsUpdated {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]bus.NotificationSettingsUpdated(nil), p.updates...)
}

type notifFixture struct {
	projection *memNotifProjection
	store      *memNotifStore
	publisher  *notifPublisherSpy
	logs       *bytes.Buffer
	srv        *httptest.Server
}

// newNotifFixture arma el caso feliz: testUserID es miembro activo con
// VIEW_CHANNEL de testServerID, que tiene un canal de texto y uno de voz.
func newNotifFixture(t *testing.T) *notifFixture {
	t.Helper()
	auth := memberOfTestChannel()
	auth.channels[voiceChannel] = domain.Channel{ID: voiceChannel, ServerID: testServerID, Name: "voz", Type: domain.ChannelTypeVoice}
	f := &notifFixture{
		projection: &memNotifProjection{memAuth: auth, servers: []string{testServerID}},
		store:      &memNotifStore{byID: map[string]domain.NotificationSetting{}},
		publisher:  &notifPublisherSpy{},
		logs:       &bytes.Buffer{},
	}
	logger := slog.New(slog.NewTextHandler(f.logs, nil))
	h := transport.NewNotificationSettings(f.projection, f.store, f.publisher, logger)

	mux := http.NewServeMux()
	mux.HandleFunc("GET "+notifBase, h.List)
	mux.HandleFunc("PUT "+notifBase+"/servers/{serverId}", h.PutServer)
	mux.HandleFunc("DELETE "+notifBase+"/servers/{serverId}", h.DeleteServer)
	mux.HandleFunc("PUT "+notifBase+"/channels/{channelId}", h.PutChannel)
	mux.HandleFunc("DELETE "+notifBase+"/channels/{channelId}", h.DeleteChannel)
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

// do manda el pedido como testUserID, con un correlationId conocido.
func (f *notifFixture) do(t *testing.T, method, path, body string) (httpReply, string) {
	t.Helper()
	return f.doAs(t, testUserID, method, path, body)
}

// doAs ya leyó y cerró el body, así que devuelve un httpReply y nadie tiene que
// cerrarlo.
func (f *notifFixture) doAs(t *testing.T, user, method, path, body string) (httpReply, string) {
	t.Helper()
	req, err := http.NewRequest(method, f.srv.URL+path, strings.NewReader(body))
	require.NoError(t, err)
	if user != "" {
		req.Header.Set("X-User-Id", user)
	}
	req.Header.Set("X-Correlation-Id", "corr-notif-1")
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	return httpReply{StatusCode: res.StatusCode, Header: res.Header}, string(raw)
}

func decodeEntry(t *testing.T, raw string) realtime.NotificationSettingEntry {
	t.Helper()
	var env struct {
		Data realtime.NotificationSettingEntry `json:"data"`
	}
	require.NoError(t, json.Unmarshal([]byte(raw), &env), raw)
	return env.Data
}

func strPtr(s string) *string { return &s }

func serverPath() string  { return notifBase + "/servers/" + testServerID }
func channelPath() string { return notifBase + "/channels/" + testChannelID }

func TestPutServer_SavesAndPublishes(t *testing.T) {
	f := newNotifFixture(t)
	before := time.Now().Add(-time.Second)

	res, body := f.do(t, http.MethodPut, serverPath(), `{"level":"all","muted":false}`)

	require.Equal(t, http.StatusOK, res.StatusCode, body)
	got := decodeEntry(t, body)
	assert.Equal(t, "server", got.ScopeType)
	assert.Equal(t, testServerID, got.ScopeID)
	assert.Equal(t, testServerID, got.ServerID, "a server setting carries its own id as serverId")
	assert.Equal(t, strPtr("all"), got.Level)
	assert.False(t, got.Muted)
	assert.True(t, got.UpdatedAt.After(before), "updatedAt = %v, want a fresh timestamp", got.UpdatedAt)

	updates := f.publisher.published()
	require.Len(t, updates, 1, "got = %d events, want exactly 1 (CA1 de SCRUM-78)", len(updates))
	assert.Equal(t, testUserID, updates[0].UserID)
	assert.Equal(t, got, updates[0].Setting)
	assert.Equal(t, "corr-notif-1", f.publisher.correlationID)
	assert.NoError(t, f.publisher.ctxErr, "the publish must not depend on the request context")
}

func TestPutServer_TheSameRequestTwiceDoesNotPublishAgain(t *testing.T) {
	f := newNotifFixture(t)
	_, _ = f.do(t, http.MethodPut, serverPath(), `{"level":"all","muted":true}`)

	res, body := f.do(t, http.MethodPut, serverPath(), `{"level":"all","muted":true}`)

	require.Equal(t, http.StatusOK, res.StatusCode, body)
	assert.Len(t, f.publisher.published(), 1, "got more than 1 event: an idempotent PUT must not tell the other sessions again")
}

func TestPutServer_MutingKeepsTheChosenLevel(t *testing.T) {
	f := newNotifFixture(t)
	_, _ = f.do(t, http.MethodPut, serverPath(), `{"level":"all","muted":false}`)

	_, body := f.do(t, http.MethodPut, serverPath(), `{"level":"all","muted":true}`)
	muted := decodeEntry(t, body)
	_, body = f.do(t, http.MethodPut, serverPath(), `{"level":"all","muted":false}`)
	unmuted := decodeEntry(t, body)

	assert.True(t, muted.Muted)
	assert.Equal(t, strPtr("all"), muted.Level, "muting must not touch the level")
	assert.False(t, unmuted.Muted, "CA3 de SCRUM-77: unmuting must be possible")
	assert.Equal(t, strPtr("all"), unmuted.Level, "unmuting must give the chosen level back")
	assert.Len(t, f.publisher.published(), 3)
}

func TestPutServer_RejectsANonMember(t *testing.T) {
	f := newNotifFixture(t)

	res, _ := f.doAs(t, otherUserID, http.MethodPut, serverPath(), `{"level":"all","muted":false}`)

	assert.Equal(t, http.StatusForbidden, res.StatusCode)
	assert.Empty(t, f.store.byID, "a non-member must not leave anything saved")
	assert.Empty(t, f.publisher.published())
}

func TestPutServer_RejectsABadBody(t *testing.T) {
	bodies := map[string]string{
		"missing level": `{"muted":false}`,
		"missing muted": `{"level":"all"}`,
		"unknown level": `{"level":"loud","muted":false}`,
		"upper case":    `{"level":"ALL","muted":false}`,
		"level number":  `{"level":3,"muted":false}`,
		"muted string":  `{"level":"all","muted":"yes"}`,
		"not json":      `level=all`,
		"empty":         ``,
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			f := newNotifFixture(t)

			res, raw := f.do(t, http.MethodPut, serverPath(), body)

			assert.Equal(t, http.StatusBadRequest, res.StatusCode, raw)
			assert.Empty(t, f.store.byID, "an invalid body must not be saved")
			assert.Empty(t, f.publisher.published())
		})
	}
}

func TestPutServer_ANullLevelInheritsAndIsValid(t *testing.T) {
	f := newNotifFixture(t)

	res, body := f.do(t, http.MethodPut, serverPath(), `{"level":null,"muted":true}`)

	require.Equal(t, http.StatusOK, res.StatusCode, body)
	got := decodeEntry(t, body)
	assert.Nil(t, got.Level)
	assert.True(t, got.Muted)
	assert.Contains(t, body, `"level":null`, "an inheriting level must be written as null, not omitted")
}

func TestPutServer_RejectsAMalformedServerID(t *testing.T) {
	f := newNotifFixture(t)

	res, _ := f.do(t, http.MethodPut, notifBase+"/servers/not-a-uuid", `{"level":"all","muted":false}`)

	assert.Equal(t, http.StatusBadRequest, res.StatusCode)
}

func TestPutChannel_SavesWithTheChannelsServer(t *testing.T) {
	f := newNotifFixture(t)

	res, body := f.do(t, http.MethodPut, channelPath(), `{"level":"none","muted":false}`)

	require.Equal(t, http.StatusOK, res.StatusCode, body)
	got := decodeEntry(t, body)
	assert.Equal(t, "channel", got.ScopeType)
	assert.Equal(t, testChannelID, got.ScopeID)
	assert.Equal(t, testServerID, got.ServerID, "a channel setting carries its server, so leaving the server can remove it")
	assert.Len(t, f.publisher.published(), 1)
}

func TestPutChannel_AuthorizesBeforeReadingTheBody(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(f *notifFixture)
		path   string
		want   int
	}{
		{"without VIEW_CHANNEL", func(f *notifFixture) {
			f.projection.permissions[testServerID+":"+testUserID] = domain.PermissionSendMessages
		}, channelPath(), http.StatusForbidden},
		{"not a member", func(f *notifFixture) { delete(f.projection.members, testServerID+":"+testUserID) }, channelPath(), http.StatusForbidden},
		{"unknown channel", func(*notifFixture) {}, notifBase + "/channels/" + notifLeftChannelID, http.StatusNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newNotifFixture(t)
			tt.mutate(f)

			// Un body inválido: si se leyera antes de autorizar, sería un 400.
			res, raw := f.do(t, http.MethodPut, tt.path, `not json`)

			assert.Equal(t, tt.want, res.StatusCode, raw)
			assert.Empty(t, f.store.byID)
			assert.Empty(t, f.publisher.published())
		})
	}
}

func TestPutChannel_RejectsAVoiceChannel(t *testing.T) {
	f := newNotifFixture(t)

	res, raw := f.do(t, http.MethodPut, notifBase+"/channels/"+voiceChannel, `{"level":"all","muted":false}`)

	assert.Equal(t, http.StatusBadRequest, res.StatusCode, raw)
	assert.Empty(t, f.store.byID, "a voice channel has no messages to notify about")
}

func TestPutChannel_RejectsABadBody(t *testing.T) {
	f := newNotifFixture(t)

	res, _ := f.do(t, http.MethodPut, channelPath(), `{"level":"loud","muted":false}`)

	assert.Equal(t, http.StatusBadRequest, res.StatusCode)
}

func TestDeleteServer_PublishesTheDefaultAndReturns204(t *testing.T) {
	f := newNotifFixture(t)
	_, _ = f.do(t, http.MethodPut, serverPath(), `{"level":"none","muted":true}`)

	res, body := f.do(t, http.MethodDelete, serverPath(), "")

	require.Equal(t, http.StatusNoContent, res.StatusCode, body)
	assert.Empty(t, f.store.byID)
	updates := f.publisher.published()
	require.Len(t, updates, 2)
	got := updates[1].Setting
	assert.Nil(t, got.Level, "a DELETE reaches the other sessions as level null")
	assert.False(t, got.Muted, "a DELETE reaches the other sessions as muted false")
	assert.Equal(t, "server", got.ScopeType)
	assert.Equal(t, testServerID, got.ServerID)
}

func TestDeleteServer_WithNothingSavedDoesNotPublish(t *testing.T) {
	f := newNotifFixture(t)

	res, _ := f.do(t, http.MethodDelete, serverPath(), "")

	assert.Equal(t, http.StatusNoContent, res.StatusCode)
	assert.Empty(t, f.publisher.published(), "nothing was deleted, so nothing may be published")
}

func TestDeleteServer_DoesNotTouchTheChannelsOfTheServer(t *testing.T) {
	f := newNotifFixture(t)
	_, _ = f.do(t, http.MethodPut, channelPath(), `{"level":"all","muted":false}`)
	_, _ = f.do(t, http.MethodPut, serverPath(), `{"level":"none","muted":false}`)

	_, _ = f.do(t, http.MethodDelete, serverPath(), "")

	require.Len(t, f.store.byID, 1)
	_, stillThere := f.store.byID[notifKey(testUserID, domain.ScopeChannel, testChannelID)]
	assert.True(t, stillThere, "deleting the server setting must leave its channels' settings alone")
}

func TestDeleteServer_RejectsANonMember(t *testing.T) {
	f := newNotifFixture(t)

	res, _ := f.doAs(t, otherUserID, http.MethodDelete, serverPath(), "")

	assert.Equal(t, http.StatusForbidden, res.StatusCode)
}

func TestDeleteChannel_DoesNotNeedViewChannelNorTheChannel(t *testing.T) {
	f := newNotifFixture(t)
	_, _ = f.do(t, http.MethodPut, channelPath(), `{"level":"all","muted":true}`)
	// El usuario perdió el acceso, y el canal ya no está en la proyección.
	f.projection.permissions[testServerID+":"+testUserID] = 0
	delete(f.projection.channels, testChannelID)

	res, _ := f.do(t, http.MethodDelete, channelPath(), "")

	require.Equal(t, http.StatusNoContent, res.StatusCode)
	assert.Empty(t, f.store.byID, "whoever lost access must still be able to clean up what they saved")
	updates := f.publisher.published()
	require.Len(t, updates, 2)
	assert.Equal(t, testServerID, updates[1].Setting.ServerID, "the serverId comes from the deleted setting, not from the projection")
	assert.Nil(t, updates[1].Setting.Level)
}

func TestDeleteChannel_WithNothingSavedDoesNotPublish(t *testing.T) {
	f := newNotifFixture(t)

	res, _ := f.do(t, http.MethodDelete, channelPath(), "")

	assert.Equal(t, http.StatusNoContent, res.StatusCode)
	assert.Empty(t, f.publisher.published())
}

func TestDeleteChannel_CannotRemoveSomeoneElsesSetting(t *testing.T) {
	f := newNotifFixture(t)
	_, _ = f.do(t, http.MethodPut, channelPath(), `{"level":"all","muted":true}`)

	res, _ := f.doAs(t, otherUserID, http.MethodDelete, channelPath(), "")

	assert.Equal(t, http.StatusNoContent, res.StatusCode)
	assert.Len(t, f.store.byID, 1, "another user's DELETE must not remove my setting")
	assert.Len(t, f.publisher.published(), 1)
}

func TestList_ReturnsOnlyServersWhereTheUserIsAMember(t *testing.T) {
	f := newNotifFixture(t)
	_, _ = f.do(t, http.MethodPut, serverPath(), `{"level":"all","muted":false}`)
	_, _ = f.do(t, http.MethodPut, channelPath(), `{"level":null,"muted":true}`)
	// Un ajuste de un servidor que el usuario dejó y cuyo borrado todavía no se procesó.
	f.store.byID[notifKey(testUserID, domain.ScopeServer, notifLeftServerID)] = domain.NotificationSetting{
		UserID: testUserID, ScopeType: domain.ScopeServer, ScopeID: notifLeftServerID, ServerID: notifLeftServerID, Muted: true,
	}

	res, body := f.do(t, http.MethodGet, notifBase, "")

	require.Equal(t, http.StatusOK, res.StatusCode, body)
	var env struct {
		Data []realtime.NotificationSettingEntry `json:"data"`
	}
	require.NoError(t, json.Unmarshal([]byte(body), &env))
	assert.Len(t, env.Data, 2)
	for _, e := range env.Data {
		assert.Equal(t, testServerID, e.ServerID, "a server the user left must not show up")
	}
}

func TestList_WithNothingSavedIsAnEmptyArray(t *testing.T) {
	f := newNotifFixture(t)

	res, body := f.do(t, http.MethodGet, notifBase, "")

	require.Equal(t, http.StatusOK, res.StatusCode)
	assert.JSONEq(t, `{"data":[]}`, body, "the contract requires an array, never null")
}

func TestList_OnlyReturnsTheCallersSettings(t *testing.T) {
	f := newNotifFixture(t)
	f.projection.servers = []string{testServerID}
	_, _ = f.do(t, http.MethodPut, serverPath(), `{"level":"all","muted":false}`)

	_, body := f.doAs(t, otherUserID, http.MethodGet, notifBase, "")

	assert.JSONEq(t, `{"data":[]}`, body)
}

func TestNotificationSettings_RequireAnIdentity(t *testing.T) {
	routes := []struct{ method, path string }{
		{http.MethodGet, notifBase},
		{http.MethodPut, serverPath()},
		{http.MethodDelete, serverPath()},
		{http.MethodPut, channelPath()},
		{http.MethodDelete, channelPath()},
	}
	for _, r := range routes {
		t.Run(r.method+" "+r.path, func(t *testing.T) {
			f := newNotifFixture(t)

			res, _ := f.doAs(t, "", r.method, r.path, `{"level":"all","muted":false}`)

			assert.Equal(t, http.StatusUnauthorized, res.StatusCode)
			assert.Empty(t, f.store.byID)
		})
	}
}

func TestNotificationSettings_AStoreFailureIsA500WithoutTheCause(t *testing.T) {
	routes := []struct{ method, path, body string }{
		{http.MethodGet, notifBase, ""},
		{http.MethodPut, serverPath(), `{"level":"all","muted":false}`},
		{http.MethodDelete, serverPath(), ""},
		{http.MethodPut, channelPath(), `{"level":"all","muted":false}`},
		{http.MethodDelete, channelPath(), ""},
	}
	for _, r := range routes {
		t.Run(r.method+" "+r.path, func(t *testing.T) {
			f := newNotifFixture(t)
			f.store.err = errors.New(notifSecretCauseMsg)

			res, body := f.do(t, r.method, r.path, r.body)

			assert.Equal(t, http.StatusInternalServerError, res.StatusCode)
			assert.NotContains(t, body, "secret", "the cause goes to the logs, never to the response body")
			assert.Contains(t, f.logs.String(), "corr-notif-1", "the log must carry the correlationId")
			assert.Empty(t, f.publisher.published())
		})
	}
}

func TestNotificationSettings_AProjectionFailureIsA500(t *testing.T) {
	f := newNotifFixture(t)
	f.projection.memberErr = errors.New(notifSecretCauseMsg)

	res, body := f.do(t, http.MethodPut, serverPath(), `{"level":"all","muted":false}`)

	assert.Equal(t, http.StatusInternalServerError, res.StatusCode)
	assert.NotContains(t, body, "secret")
}

func TestNotificationSettings_APublishFailureStillAnswersOK(t *testing.T) {
	f := newNotifFixture(t)
	f.publisher.err = errors.New("broker down")

	res, body := f.do(t, http.MethodPut, serverPath(), `{"level":"all","muted":false}`)

	require.Equal(t, http.StatusOK, res.StatusCode, "the setting is already saved: the request succeeded")
	assert.Equal(t, strPtr("all"), decodeEntry(t, body).Level)
	assert.Contains(t, f.logs.String(), "publish chat.notification-settings.updated failed")
	assert.Len(t, f.store.byID, 1)
}
