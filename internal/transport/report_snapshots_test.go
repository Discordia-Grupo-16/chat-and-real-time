package transport_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

var (
	reportServerID = uuid.NewString()
	reportUserID   = uuid.NewString()
)

type fakeMemberAccess struct {
	access domain.MemberAccess
	err    error
}

func (f *fakeMemberAccess) MemberAccess(_ context.Context, _, _ string) (domain.MemberAccess, error) {
	return f.access, f.err
}

type fakeSnapshotReader struct {
	snapshots    []domain.ReportSnapshot
	err          error
	askedServer  string
	askedMessage []string
}

func (f *fakeSnapshotReader) ByMessages(_ context.Context, serverID string, messageIDs []string) ([]domain.ReportSnapshot, error) {
	f.askedServer = serverID
	f.askedMessage = messageIDs
	return f.snapshots, f.err
}

var moderator = domain.MemberAccess{Active: true, Permissions: domain.PermissionViewChannel | domain.PermissionModerateMembers}

func reportSnapshotsRequest(messageIDs string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/servers/"+reportServerID+"/report-snapshots?messageIds="+messageIDs, nil)
	r.SetPathValue("serverId", reportServerID)
	r.Header.Set("X-User-Id", reportUserID)
	return r
}

func serveReportSnapshots(members transport.MemberAccessReader, reader transport.ReportSnapshotReader, r *http.Request) (*httptest.ResponseRecorder, *bytes.Buffer) {
	logs := &bytes.Buffer{}
	rec := httptest.NewRecorder()
	transport.ReportSnapshots(members, reader, slog.New(slog.NewJSONHandler(logs, nil))).ServeHTTP(rec, r)
	return rec, logs
}

func TestSnapshotsReturnsCapturedAndInvalid(t *testing.T) {
	t.Parallel()
	messageID, channelID, authorID := uuid.NewString(), uuid.NewString(), uuid.NewString()
	captured, invalid := uuid.NewString(), uuid.NewString()
	created := time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)
	edited := time.Date(2026, 12, 1, 11, 30, 0, 500000000, time.UTC)
	reader := &fakeSnapshotReader{snapshots: []domain.ReportSnapshot{
		{
			ReportID: captured, ServerID: reportServerID, ChannelID: channelID, MessageID: messageID,
			Status: domain.SnapshotCaptured, AuthorID: authorID, Content: "Insulta a todos",
			CreatedAt: &created, EditedAt: &edited, CapturedAt: created,
		},
		{
			ReportID: invalid, ServerID: reportServerID, ChannelID: channelID, MessageID: messageID,
			Status: domain.SnapshotInvalid, InvalidReason: domain.SnapshotInvalidOwnMessage, CapturedAt: created,
		},
	}}

	rec, _ := serveReportSnapshots(&fakeMemberAccess{access: moderator}, reader, reportSnapshotsRequest(messageID))

	require.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"data": [
		{"reportId": "`+captured+`", "messageId": "`+messageID+`", "channelId": "`+channelID+`",
		 "status": "captured", "authorId": "`+authorID+`", "content": "Insulta a todos", "attachments": [],
		 "createdAt": "2026-12-01T11:00:00Z", "editedAt": "2026-12-01T11:30:00.5Z", "deletedAt": null},
		{"reportId": "`+invalid+`", "messageId": "`+messageID+`", "channelId": "`+channelID+`",
		 "status": "invalid", "authorId": null, "content": null, "attachments": [],
		 "createdAt": null, "editedAt": null, "deletedAt": null}
	]}`, rec.Body.String())
	assert.NotContains(t, rec.Body.String(), "own-message", "the invalid reason is for the logs only")
}

func TestSnapshotsReturnTheAttachments(t *testing.T) {
	t.Parallel()
	messageID, channelID, authorID, reportID := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	created := time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)
	reader := &fakeSnapshotReader{snapshots: []domain.ReportSnapshot{{
		ReportID: reportID, ServerID: reportServerID, ChannelID: channelID, MessageID: messageID,
		Status: domain.SnapshotCaptured, AuthorID: authorID, CreatedAt: &created, CapturedAt: created,
		Attachments: []domain.Attachment{
			{URL: "https://res.cloudinary.com/demo/raw/upload/reglas.pdf", Filename: "reglas.pdf", ContentType: "application/pdf"},
		},
	}}}

	rec, _ := serveReportSnapshots(&fakeMemberAccess{access: moderator}, reader, reportSnapshotsRequest(messageID))

	require.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"data": [
		{"reportId": "`+reportID+`", "messageId": "`+messageID+`", "channelId": "`+channelID+`",
		 "status": "captured", "authorId": "`+authorID+`", "content": "",
		 "attachments": [{"url": "https://res.cloudinary.com/demo/raw/upload/reglas.pdf", "filename": "reglas.pdf", "contentType": "application/pdf"}],
		 "createdAt": "2026-12-01T11:00:00Z", "editedAt": null, "deletedAt": null}
	]}`, rec.Body.String())
}

func TestSnapshotsWithoutModerateMembers403(t *testing.T) {
	t.Parallel()
	member := &fakeMemberAccess{access: domain.MemberAccess{Active: true, Permissions: domain.PermissionViewChannel}}
	reader := &fakeSnapshotReader{}

	rec, _ := serveReportSnapshots(member, reader, reportSnapshotsRequest(uuid.NewString()))

	assert.Equal(t, http.StatusForbidden, rec.Code)
	assert.Contains(t, rec.Body.String(), "No tenés permiso para ver los reportes")
	assert.Empty(t, reader.askedServer, "nothing is read without the permission")
}

func TestSnapshotsFormerModerator403(t *testing.T) {
	t.Parallel()
	gone := &fakeMemberAccess{access: domain.MemberAccess{Active: false, Permissions: moderator.Permissions}}

	rec, _ := serveReportSnapshots(gone, &fakeSnapshotReader{}, reportSnapshotsRequest(uuid.NewString()))

	assert.Equal(t, http.StatusForbidden, rec.Code)
}

func TestSnapshotsOnlyFromThatServer(t *testing.T) {
	t.Parallel()
	reader := &fakeSnapshotReader{}
	first, second := uuid.NewString(), uuid.NewString()

	rec, _ := serveReportSnapshots(&fakeMemberAccess{access: moderator}, reader, reportSnapshotsRequest(first+","+second))

	require.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"data": []}`, rec.Body.String())
	assert.Equal(t, reportServerID, reader.askedServer)
	assert.Equal(t, []string{first, second}, reader.askedMessage)
}

func TestSnapshotsRejectsMoreThan50Ids(t *testing.T) {
	t.Parallel()
	ids := make([]string, 51)
	for i := range ids {
		ids[i] = uuid.NewString()
	}

	rec, _ := serveReportSnapshots(&fakeMemberAccess{access: moderator}, &fakeSnapshotReader{}, reportSnapshotsRequest(strings.Join(ids, ",")))

	assert.Equal(t, http.StatusUnprocessableEntity, rec.Code)
}

func TestSnapshotsRejectsBadOrMissingIds(t *testing.T) {
	t.Parallel()
	for _, ids := range []string{"", "no-es-un-uuid", uuid.NewString() + ",,"} {
		rec, _ := serveReportSnapshots(&fakeMemberAccess{access: moderator}, &fakeSnapshotReader{}, reportSnapshotsRequest(ids))

		assert.Equal(t, http.StatusUnprocessableEntity, rec.Code, "messageIds=%q", ids)
	}
}

func TestSnapshotsWithoutUser401(t *testing.T) {
	t.Parallel()
	r := reportSnapshotsRequest(uuid.NewString())
	r.Header.Del("X-User-Id")

	rec, _ := serveReportSnapshots(&fakeMemberAccess{access: moderator}, &fakeSnapshotReader{}, r)

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
}

func TestSnapshotsStoreFailure500WithoutContentInTheLogs(t *testing.T) {
	t.Parallel()
	reader := &fakeSnapshotReader{err: errors.New("mongo down")}

	rec, logs := serveReportSnapshots(&fakeMemberAccess{access: moderator}, reader, reportSnapshotsRequest(uuid.NewString()))

	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Contains(t, logs.String(), "mongo down")
}
