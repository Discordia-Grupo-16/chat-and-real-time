package transport_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

const (
	snapshotServerID  = "0b9a3f57-2a71-4c1e-8f2a-7c1d4b2e9c10"
	snapshotUserID    = "a3d5f8e2-9b0c-4f4e-b1a7-5d2c8e6f3b44"
	snapshotChannelA  = "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a01"
	snapshotChannelB  = "9f1c0b6e-2a4d-4c1e-9b7a-1d2e3f4a5b6c"
	snapshotOtherUser = "7e8f9a0b-1c2d-4e3f-8a4b-5c6d7e8f9a0b"
	snapshotCorrID    = "5e6f7a8b-9c0d-4e1f-8a2b-3c4d5e6f7a8b"
)

var (
	errProjectionDown = errors.New("projection down")
	errRosterDown     = errors.New("roster down")
)

// fakeViewer es un transport.ServerViewer: contesta lo mismo para cualquiera y
// anota a quién le preguntaron.
type fakeViewer struct {
	canView bool
	err     error

	askedServer string
	askedUser   string
}

func (f *fakeViewer) CanViewServer(_ context.Context, serverID, userID string) (bool, error) {
	f.askedServer, f.askedUser = serverID, userID
	return f.canView, f.err
}

// fakeRoster es un transport.VoiceRosterReader.
type fakeRoster struct {
	rooms []domain.VoiceRoom
	err   error

	askedServer string
}

func (f *fakeRoster) ByServer(_ context.Context, serverID string) ([]domain.VoiceRoom, error) {
	f.askedServer = serverID
	return f.rooms, f.err
}

func snapshotRequest() *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/servers/"+snapshotServerID+"/voice-participants", nil)
	r.SetPathValue("serverId", snapshotServerID)
	r.Header.Set("X-User-Id", snapshotUserID)
	r.Header.Set("X-Correlation-Id", snapshotCorrID)
	return r
}

func serveSnapshot(viewer transport.ServerViewer, roster transport.VoiceRosterReader, r *http.Request) (*httptest.ResponseRecorder, *bytes.Buffer) {
	logs := &bytes.Buffer{}
	rec := httptest.NewRecorder()
	transport.VoiceParticipants(viewer, roster, slog.New(slog.NewJSONHandler(logs, nil))).ServeHTTP(rec, r)
	return rec, logs
}

func TestVoiceParticipants_MemberWhoCanViewGetsTheRoomsWithPeople(t *testing.T) {
	t.Parallel()
	viewer := &fakeViewer{canView: true}
	roster := &fakeRoster{rooms: []domain.VoiceRoom{
		{
			ChannelID: snapshotChannelA,
			ServerID:  snapshotServerID,
			Participants: []domain.VoiceParticipant{
				{UserID: snapshotUserID, JoinedAt: time.Date(2026, 11, 3, 15, 0, 0, 0, time.UTC)},
				{UserID: snapshotOtherUser, JoinedAt: time.Date(2026, 11, 3, 15, 1, 30, 500000000, time.UTC)},
			},
			SyncedAt: time.Date(2026, 11, 3, 15, 4, 5, 123000000, time.UTC),
		},
		{
			ChannelID:    snapshotChannelB,
			ServerID:     snapshotServerID,
			Participants: []domain.VoiceParticipant{{UserID: snapshotOtherUser, JoinedAt: time.Date(2026, 11, 3, 14, 0, 0, 0, time.UTC)}},
			SyncedAt:     time.Date(2026, 11, 3, 15, 2, 0, 0, time.UTC),
		},
	}}

	rec, _ := serveSnapshot(viewer, roster, snapshotRequest())

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	assert.JSONEq(t, `{"data": [
		{
			"channelId": "`+snapshotChannelA+`",
			"participants": [
				{"userId": "`+snapshotUserID+`", "joinedAt": "2026-11-03T15:00:00Z"},
				{"userId": "`+snapshotOtherUser+`", "joinedAt": "2026-11-03T15:01:30.5Z"}
			],
			"syncedAt": "2026-11-03T15:04:05.123Z"
		},
		{
			"channelId": "`+snapshotChannelB+`",
			"participants": [{"userId": "`+snapshotOtherUser+`", "joinedAt": "2026-11-03T14:00:00Z"}],
			"syncedAt": "2026-11-03T15:02:00Z"
		}
	]}`, rec.Body.String())
	assert.Equal(t, snapshotServerID, viewer.askedServer)
	assert.Equal(t, snapshotUserID, viewer.askedUser)
	assert.Equal(t, snapshotServerID, roster.askedServer)
}

func TestVoiceParticipants_ServerWithoutPeopleGetsAnEmptyArrayNotNull(t *testing.T) {
	t.Parallel()

	rec, _ := serveSnapshot(&fakeViewer{canView: true}, &fakeRoster{}, snapshotRequest())

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"data": []}`, rec.Body.String())
}

func TestVoiceParticipants_WithoutVoiceConfiguredGetsAnEmptyArray(t *testing.T) {
	t.Parallel()

	rec, _ := serveSnapshot(&fakeViewer{canView: true}, nil, snapshotRequest())

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"data": []}`, rec.Body.String())
}

func TestVoiceParticipants_WhoCannotViewTheServerGets403WithoutReadingTheRoster(t *testing.T) {
	t.Parallel()
	// Cubre al no miembro y al miembro sin VIEW_CHANNEL: para el handler son
	// lo mismo, CanViewServer devuelve false.
	roster := &fakeRoster{rooms: []domain.VoiceRoom{{ChannelID: snapshotChannelA, ServerID: snapshotServerID}}}

	rec, _ := serveSnapshot(&fakeViewer{canView: false}, roster, snapshotRequest())

	assert.Equal(t, http.StatusForbidden, rec.Code)
	assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
	assert.Empty(t, roster.askedServer, "sin permiso no se lee la sala: no se filtra quién está conectado")
	assert.NotContains(t, rec.Body.String(), snapshotChannelA)
}

func TestVoiceParticipants_InvalidIdentityGets401(t *testing.T) {
	t.Parallel()

	for name, userID := range map[string]string{"missing X-User-Id": "", "X-User-Id is not a UUID": "no-es-un-uuid"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			viewer := &fakeViewer{canView: true}
			r := snapshotRequest()
			r.Header.Del("X-User-Id")
			if userID != "" {
				r.Header.Set("X-User-Id", userID)
			}

			rec, _ := serveSnapshot(viewer, &fakeRoster{}, r)

			assert.Equal(t, http.StatusUnauthorized, rec.Code)
			assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
			assert.Empty(t, viewer.askedUser, "sin identidad no se consulta la proyección")
		})
	}
}

func TestVoiceParticipants_ProjectionFailureGets500AndLogsIt(t *testing.T) {
	t.Parallel()

	rec, logs := serveSnapshot(&fakeViewer{err: errProjectionDown}, &fakeRoster{}, snapshotRequest())

	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.NotContains(t, rec.Body.String(), errProjectionDown.Error(), "la causa se loguea, no se muestra")
	assert.Contains(t, logs.String(), `"correlationId":"`+snapshotCorrID+`"`)
	assert.Contains(t, logs.String(), `"serverId":"`+snapshotServerID+`"`)
}

func TestVoiceParticipants_RosterFailureGets500AndLogsIt(t *testing.T) {
	t.Parallel()

	rec, logs := serveSnapshot(&fakeViewer{canView: true}, &fakeRoster{err: errRosterDown}, snapshotRequest())

	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
	assert.NotContains(t, rec.Body.String(), errRosterDown.Error())
	assert.Contains(t, logs.String(), `"correlationId":"`+snapshotCorrID+`"`)
}

func TestVoiceParticipants_WithoutCorrelationIDGeneratesOneForTheLogs(t *testing.T) {
	t.Parallel()
	r := snapshotRequest()
	r.Header.Del("X-Correlation-Id")

	rec, logs := serveSnapshot(&fakeViewer{err: errProjectionDown}, &fakeRoster{}, r)

	require.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Contains(t, logs.String(), `"correlationId":"`)
	assert.NotContains(t, logs.String(), `"correlationId":""`)
}
