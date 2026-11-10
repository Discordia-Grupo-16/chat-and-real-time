package transport_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

const (
	deleteMessageID = "11111111-0000-4000-8000-000000000601"
	deleteAuthorID  = "cccccccc-0000-4000-8000-000000000003"
)

// memDeleteStore tiene la semántica de repository.MessageStore: Find encuentra
// también los borrados y SoftDelete no vuelve a escribir uno ya borrado.
type memDeleteStore struct {
	mu        sync.Mutex
	msg       domain.Message
	deleted   bool
	deletedBy string
	findErr   error
	deleteErr error
	deletes   int
}

func (s *memDeleteStore) Find(_ context.Context, channelID, messageID string) (domain.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.findErr != nil {
		return domain.Message{}, s.findErr
	}
	if s.msg.ID != messageID || s.msg.ChannelID != channelID {
		return domain.Message{}, domain.ErrMessageNotFound
	}
	return s.msg, nil
}

func (s *memDeleteStore) SoftDelete(_ context.Context, _, _, deletedBy string, now time.Time) (time.Time, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deletes++
	if s.deleteErr != nil {
		return time.Time{}, false, s.deleteErr
	}
	if s.deleted {
		return time.Time{}, false, nil
	}
	s.deleted, s.deletedBy = true, deletedBy
	return now.UTC().Truncate(time.Millisecond), true, nil
}

type recordingDeletePublisher struct {
	mu     sync.Mutex
	events []bus.MessageDeleted
	err    error
}

func (p *recordingDeletePublisher) PublishMessageDeleted(_ context.Context, msg bus.MessageDeleted, _ string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, msg)
	return p.err
}

// messageBy es un mensaje del canal de prueba escrito por author.
func messageBy(author string) *memDeleteStore {
	return &memDeleteStore{msg: domain.Message{
		ID: deleteMessageID, ChannelID: testChannelID, ServerID: testServerID, AuthorID: author,
		Content: "algo", CreatedAt: time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC),
	}}
}

// callerWith deja a testUserID como miembro activo con esos permisos.
func callerWith(permissions int64) *memAuth {
	a := memberOfTestChannel()
	a.permissions[testServerID+":"+testUserID] = permissions
	return a
}

func deleteMessage(t *testing.T, auth transport.Authorization, store transport.MessageDeleteStore, pub transport.MessageDeletePublisher, userID, channelID, messageID string) *http.Response {
	t.Helper()

	mux := http.NewServeMux()
	mux.HandleFunc("DELETE /channels/{channelId}/messages/{messageId}",
		transport.DeleteMessage(auth, store, pub, slog.New(slog.NewTextHandler(io.Discard, nil))))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	req, err := http.NewRequestWithContext(context.Background(), http.MethodDelete,
		srv.URL+"/channels/"+channelID+"/messages/"+messageID, nil)
	require.NoError(t, err)
	if userID != "" {
		req.Header.Set("X-User-Id", userID)
	}
	req.Header.Set("X-Correlation-Id", testCorrelationID)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestDeleteMessage_WhoCanDelete(t *testing.T) {
	view, send, manage := domain.PermissionViewChannel, domain.PermissionSendMessages, domain.PermissionManageMessages
	cases := []struct {
		name   string
		author string
		perms  int64
		want   int
	}{
		{"el autor borra lo suyo (CA1)", testUserID, view | send, http.StatusNoContent},
		{"el autor silenciado (sin SEND_MESSAGES) igual puede", testUserID, view, http.StatusNoContent},
		{"un moderador borra lo ajeno (CA2)", deleteAuthorID, view | manage, http.StatusNoContent},
		{"un tercero sin MANAGE_MESSAGES no puede (CA3)", deleteAuthorID, view | send, http.StatusForbidden},
		{"un moderador sin VIEW_CHANNEL no puede", deleteAuthorID, manage, http.StatusForbidden},
		{"el autor sin VIEW_CHANNEL no puede", testUserID, send, http.StatusForbidden},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, pub := messageBy(tc.author), &recordingDeletePublisher{}

			resp := deleteMessage(t, callerWith(tc.perms), store, pub, testUserID, testChannelID, deleteMessageID)
			defer func() { _ = resp.Body.Close() }()

			assert.Equal(t, tc.want, resp.StatusCode)
			if tc.want == http.StatusNoContent {
				assert.True(t, store.deleted)
				assert.Equal(t, testUserID, store.deletedBy, "deletedBy is who deleted it, not the author")
				require.Len(t, pub.events, 1, "the other instances have to hear about it")
				assert.Equal(t, bus.MessageDeleted{
					MessageID: deleteMessageID, ChannelID: testChannelID, ServerID: testServerID, DeletedAt: pub.events[0].DeletedAt,
				}, pub.events[0])
				assert.False(t, pub.events[0].DeletedAt.IsZero())
				return
			}
			assert.False(t, store.deleted, "a refused delete must not write")
			assert.Zero(t, store.deletes)
			assert.Empty(t, pub.events)
		})
	}
}

func TestDeleteMessage_AlreadyDeleted_AnswersNoContentWithoutPublishing(t *testing.T) {
	store, pub := messageBy(testUserID), &recordingDeletePublisher{}
	store.deleted = true

	resp := deleteMessage(t, memberOfTestChannel(), store, pub, testUserID, testChannelID, deleteMessageID)
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusNoContent, resp.StatusCode, "a retried delete is not an error")
	assert.Empty(t, pub.events, "a retry must not tell the others twice")
}

func TestDeleteMessage_Errors(t *testing.T) {
	notMember := memberOfTestChannel()
	notMember.members[testServerID+":"+testUserID] = false
	channelReadFails := memberOfTestChannel()
	channelReadFails.channelErr = errEditBackend
	memberReadFails := memberOfTestChannel()
	memberReadFails.memberErr = errEditBackend
	findFails := messageBy(testUserID)
	findFails.findErr = errEditBackend
	deleteFails := messageBy(testUserID)
	deleteFails.deleteErr = errEditBackend
	vanished := messageBy(testUserID)
	vanished.deleteErr = domain.ErrMessageNotFound

	cases := []struct {
		name      string
		auth      *memAuth
		store     *memDeleteStore
		user      string
		channelID string
		messageID string
		want      int
	}{
		{"sin X-User-Id", memberOfTestChannel(), messageBy(testUserID), "", testChannelID, deleteMessageID, http.StatusUnauthorized},
		{"channelId inválido", memberOfTestChannel(), messageBy(testUserID), testUserID, "no-es-uuid", deleteMessageID, http.StatusBadRequest},
		{"messageId inválido", memberOfTestChannel(), messageBy(testUserID), testUserID, testChannelID, "no-es-uuid", http.StatusBadRequest},
		{"canal inexistente", memberOfTestChannel(), messageBy(testUserID), testUserID, "11111111-2222-4333-8444-555555555555", deleteMessageID, http.StatusNotFound},
		{"no es miembro", notMember, messageBy(testUserID), testUserID, testChannelID, deleteMessageID, http.StatusForbidden},
		{"mensaje inexistente", memberOfTestChannel(), messageBy(testUserID), testUserID, testChannelID, "11111111-0000-4000-8000-000000000999", http.StatusNotFound},
		{"desapareció entre leer y borrar", memberOfTestChannel(), vanished, testUserID, testChannelID, deleteMessageID, http.StatusNotFound},
		{"falla leyendo el canal", channelReadFails, messageBy(testUserID), testUserID, testChannelID, deleteMessageID, http.StatusInternalServerError},
		{"falla leyendo la membresía", memberReadFails, messageBy(testUserID), testUserID, testChannelID, deleteMessageID, http.StatusInternalServerError},
		{"falla leyendo el mensaje", memberOfTestChannel(), findFails, testUserID, testChannelID, deleteMessageID, http.StatusInternalServerError},
		{"falla borrando", memberOfTestChannel(), deleteFails, testUserID, testChannelID, deleteMessageID, http.StatusInternalServerError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pub := &recordingDeletePublisher{}

			resp := deleteMessage(t, tc.auth, tc.store, pub, tc.user, tc.channelID, tc.messageID)
			defer func() { _ = resp.Body.Close() }()

			assert.Equal(t, tc.want, resp.StatusCode)
			assert.Equal(t, "application/problem+json", resp.Header.Get("Content-Type"))
			assert.Empty(t, pub.events, "a failed delete must not reach any client")
		})
	}
}

// Quien no ve el canal recibe 403 sin que se mire el mensaje: no puede averiguar
// si un id existe.
func TestDeleteMessage_WithoutAccessToTheChannel_DoesNotLookAtTheMessage(t *testing.T) {
	store := messageBy(testUserID)
	store.findErr = errEditBackend // si se mirara el mensaje, sería un 500

	resp := deleteMessage(t, callerWith(domain.PermissionSendMessages), store, &recordingDeletePublisher{}, testUserID, testChannelID, deleteMessageID)
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
}

func TestDeleteMessage_PublishFailure_StillAnswersNoContent(t *testing.T) {
	store, pub := messageBy(testUserID), &recordingDeletePublisher{err: errEditBackend}

	resp := deleteMessage(t, memberOfTestChannel(), store, pub, testUserID, testChannelID, deleteMessageID)
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusNoContent, resp.StatusCode, "the delete is already saved, so the request went well")
	assert.True(t, store.deleted)
}
