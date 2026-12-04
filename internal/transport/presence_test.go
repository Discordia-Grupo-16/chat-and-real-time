package transport_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/presence"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

// fakePresence hace de proyección, de store de estados y de servicio.
type fakePresence struct {
	member  bool
	members []string
	states  map[string]presence.State

	memberErr, listErr, statesErr, setErr error

	set []presence.Manual
}

func (f *fakePresence) IsActiveMember(context.Context, string, string) (bool, error) {
	return f.member, f.memberErr
}

func (f *fakePresence) ServerMembers(context.Context, string) ([]string, error) {
	return f.members, f.listErr
}

func (f *fakePresence) States(context.Context, []string) (map[string]presence.State, error) {
	return f.states, f.statesErr
}

func (f *fakePresence) SetManual(_ context.Context, _ string, manual presence.Manual) error {
	f.set = append(f.set, manual)
	return f.setErr
}

func getPresence(f *fakePresence, serverID, userID string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, "/servers/"+serverID+"/presence", nil)
	r.SetPathValue("serverId", serverID)
	r.Header.Set("X-User-Id", userID)
	rec := httptest.NewRecorder()
	transport.ServerPresence(f, f, slog.New(slog.DiscardHandler)).ServeHTTP(rec, r)
	return rec
}

func putPresence(f *fakePresence, userID, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPut, "/users/me/presence", strings.NewReader(body))
	r.Header.Set("X-User-Id", userID)
	rec := httptest.NewRecorder()
	transport.SetPresence(f, slog.New(slog.DiscardHandler)).ServeHTTP(rec, r)
	return rec
}

func TestServerPresence_ReturnsOnlyWhoIsNotOffline(t *testing.T) {
	at := time.Date(2026, 11, 22, 15, 4, 5, 123000000, time.UTC)
	f := &fakePresence{
		member:  true,
		members: []string{"a", "b", "c", "d", "e", "f"},
		states: map[string]presence.State{
			"a": {Status: presence.StatusOnline, UpdatedAt: at},
			"b": {Status: presence.StatusIdle, UpdatedAt: at},
			"c": {Status: presence.StatusDND, UpdatedAt: at},
			"d": {Status: presence.StatusOffline, Manual: presence.ManualInvisible, UpdatedAt: at},
			"e": {UpdatedAt: at}, // un cambio que no se pudo publicar
		},
	}

	rec := getPresence(f, snapshotServerID, snapshotUserID)

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"data": [
		{"userId": "a", "status": "online", "updatedAt": "2026-11-22T15:04:05.123Z"},
		{"userId": "b", "status": "idle", "updatedAt": "2026-11-22T15:04:05.123Z"},
		{"userId": "c", "status": "dnd", "updatedAt": "2026-11-22T15:04:05.123Z"}
	]}`, rec.Body.String())
}

func TestServerPresence_NobodyVisibleGetsAnEmptyArray(t *testing.T) {
	rec := getPresence(&fakePresence{member: true}, snapshotServerID, snapshotUserID)

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"data": []}`, rec.Body.String())
}

func TestServerPresence_Rejections(t *testing.T) {
	down := errors.New("mongo down")
	cases := []struct {
		name     string
		fake     fakePresence
		serverID string
		userID   string
		want     int
	}{
		{"no miembro", fakePresence{}, snapshotServerID, snapshotUserID, http.StatusForbidden},
		{"sin identidad", fakePresence{member: true}, snapshotServerID, "", http.StatusUnauthorized},
		{"serverId inválido", fakePresence{member: true}, "abc", snapshotUserID, http.StatusBadRequest},
		{"falla la membresía", fakePresence{memberErr: down}, snapshotServerID, snapshotUserID, http.StatusInternalServerError},
		{"falla la lista", fakePresence{member: true, listErr: down}, snapshotServerID, snapshotUserID, http.StatusInternalServerError},
		{"fallan los estados", fakePresence{member: true, statesErr: down}, snapshotServerID, snapshotUserID, http.StatusInternalServerError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := getPresence(&tc.fake, tc.serverID, tc.userID)

			assert.Equal(t, tc.want, rec.Code)
			assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
		})
	}
}

func TestSetPresence_SavesEveryContractValue(t *testing.T) {
	f := &fakePresence{}

	for _, body := range []string{`{"manual":"dnd"}`, `{"manual":"invisible"}`, `{"manual":null}`} {
		assert.Equal(t, http.StatusNoContent, putPresence(f, snapshotUserID, body).Code, body)
	}

	assert.Equal(t, []presence.Manual{presence.ManualDND, presence.ManualInvisible, presence.ManualNone}, f.set)
}

func TestSetPresence_InvalidBodiesGet400WithoutSaving(t *testing.T) {
	f := &fakePresence{}

	for _, body := range []string{``, `nope`, `null`, `{}`, `{"manual":""}`, `{"manual":"online"}`, `{"manual":3}`} {
		assert.Equal(t, http.StatusBadRequest, putPresence(f, snapshotUserID, body).Code, body)
	}

	assert.Empty(t, f.set)
}

func TestSetPresence_IdentityAndStoreFailures(t *testing.T) {
	assert.Equal(t, http.StatusUnauthorized, putPresence(&fakePresence{}, "", `{"manual":"dnd"}`).Code)

	f := &fakePresence{setErr: errors.New("mongo down")}
	assert.Equal(t, http.StatusInternalServerError, putPresence(f, snapshotUserID, `{"manual":"dnd"}`).Code)
}
