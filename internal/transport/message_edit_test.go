package transport_test

import (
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
	editMessageID = "11111111-0000-4000-8000-000000000501"
	editOtherUser = "bbbbbbbb-0000-4000-8000-000000000002"
)

var errEditBackend = errors.New("mongo down")

// memEditStore tiene la misma semántica que repository.MessageStore.Edit:
// solo edita lo propio y no borrado, y un contenido igual no escribe.
type memEditStore struct {
	mu      sync.Mutex
	msg     domain.Message
	deleted bool
	err     error
	calls   int
}

func (s *memEditStore) Edit(_ context.Context, channelID, messageID, authorID, content string, mentions domain.Mentions, now time.Time) (domain.Message, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.err != nil {
		return domain.Message{}, false, s.err
	}
	if s.msg.ID != messageID || s.msg.ChannelID != channelID || s.deleted {
		return domain.Message{}, false, domain.ErrMessageNotFound
	}
	if s.msg.AuthorID != authorID {
		return domain.Message{}, false, domain.ErrNotMessageAuthor
	}
	if s.msg.Content == content {
		return s.msg, false, nil
	}
	at := now.UTC().Truncate(time.Millisecond)
	s.msg.Content = content
	s.msg.Mentions = mentions
	s.msg.EditedAt = &at
	return s.msg, true, nil
}

type recordingEditPublisher struct {
	mu     sync.Mutex
	events []bus.MessageUpdated
	corr   []string
	err    error
}

func (p *recordingEditPublisher) PublishMessageUpdated(_ context.Context, msg bus.MessageUpdated, correlationID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, msg)
	p.corr = append(p.corr, correlationID)
	return p.err
}

func ownMessage() *memEditStore {
	return &memEditStore{msg: domain.Message{
		ID: editMessageID, ChannelID: testChannelID, ServerID: testServerID, AuthorID: testUserID,
		Content: "original", CreatedAt: time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC),
		ClientMessageID: "c1c2c3c4-d1d2-4e3e-8f4f-a5a6b7b8c9c0",
	}}
}

func patchMessage(t *testing.T, auth transport.Authorization, store transport.MessageEditStore, pub transport.MessageEditPublisher, userID, channelID, messageID, body string, opts ...transport.EditOption) *http.Response {
	t.Helper()

	mux := http.NewServeMux()
	mux.HandleFunc("PATCH /channels/{channelId}/messages/{messageId}",
		transport.EditMessage(auth, store, pub, 2000, slog.New(slog.NewTextHandler(io.Discard, nil)), opts...))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPatch,
		srv.URL+"/channels/"+channelID+"/messages/"+messageID, strings.NewReader(body))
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

func authWith(permissions int64) *memAuth {
	a := memberOfTestChannel()
	a.permissions[testServerID+":"+testUserID] = permissions
	return a
}

func TestEditMessage_AuthorEdits_ReturnsTheMessageAndPublishesOnce(t *testing.T) {
	store, pub := ownMessage(), &recordingEditPublisher{}

	resp := patchMessage(t, memberOfTestChannel(), store, pub, testUserID, testChannelID, editMessageID, `{"content":"corregido"}`)
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	var body struct {
		Data map[string]any `json:"data"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.Equal(t, "corregido", body.Data["content"])
	assert.NotNil(t, body.Data["editedAt"], "an edited message is marked as edited (CA1)")
	assert.Equal(t, editMessageID, body.Data["messageId"])

	require.Len(t, pub.events, 1, "the other instances have to hear about the edit (CA3)")
	assert.Equal(t, bus.MessageUpdated{
		MessageID: editMessageID, ChannelID: testChannelID, ServerID: testServerID, AuthorID: testUserID,
		Content: "corregido", EditedAt: *store.msg.EditedAt,
		Mentions: realtime.Mentions{UserIDs: []string{}, RoleIDs: []string{}},
	}, pub.events[0], "an edit without marks publishes empty lists, never null")
	assert.Equal(t, []string{testCorrelationID}, pub.corr, "the correlation id follows the request to the other instances")
}

func TestEditMessage_BannedWord_RejectsWithProblemAndDoesNotWriteOrPublish(t *testing.T) {
	store, pub := ownMessage(), &recordingEditPublisher{}
	checker := &bannedWordChecker{contains: true}

	resp := patchMessage(t, memberOfTestChannel(), store, pub, testUserID, testChannelID, editMessageID,
		`{"content":"texto prohibido"}`, transport.WithBannedWords(checker))
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	assert.Equal(t, "application/problem+json", resp.Header.Get("Content-Type"))
	var body struct {
		Detail string `json:"detail"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.Equal(t, "el mensaje contiene una palabra prohibida en este servidor", body.Detail)
	assert.Equal(t, testServerID, checker.serverID)
	assert.Equal(t, "texto prohibido", checker.content)
	assert.Zero(t, store.calls)
	assert.Equal(t, "original", store.msg.Content)
	assert.Empty(t, pub.events)
}

func TestEditMessage_BannedWordLookupFailure_IsInternalAndDoesNotWriteOrPublish(t *testing.T) {
	store, pub := ownMessage(), &recordingEditPublisher{}
	checker := &bannedWordChecker{err: errors.New("mongo down")}

	resp := patchMessage(t, memberOfTestChannel(), store, pub, testUserID, testChannelID, editMessageID,
		`{"content":"texto"}`, transport.WithBannedWords(checker))
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	assert.Equal(t, "application/problem+json", resp.Header.Get("Content-Type"))
	assert.Zero(t, store.calls)
	assert.Equal(t, "original", store.msg.Content)
	assert.Empty(t, pub.events)
}

func TestEditMessage_SameContent_ReturnsOKWithoutPublishing(t *testing.T) {
	store, pub := ownMessage(), &recordingEditPublisher{}

	resp := patchMessage(t, memberOfTestChannel(), store, pub, testUserID, testChannelID, editMessageID, `{"content":"original"}`)
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	var body struct {
		Data map[string]any `json:"data"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.Nil(t, body.Data["editedAt"], "an edit that changes nothing must not mark the message as edited")
	assert.Empty(t, pub.events, "nothing changed, so there is nothing to tell the others")
}

func TestEditMessage_SameContentOnAnAlreadyEditedMessage_DoesNotPublishAgain(t *testing.T) {
	store, pub := ownMessage(), &recordingEditPublisher{}
	before := time.Date(2026, 11, 9, 13, 0, 0, 0, time.UTC)
	store.msg.Content, store.msg.EditedAt = "corregido", &before

	resp := patchMessage(t, memberOfTestChannel(), store, pub, testUserID, testChannelID, editMessageID, `{"content":"corregido"}`)
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Empty(t, pub.events, "a retried PATCH must not tell the others twice")
	assert.True(t, store.msg.EditedAt.Equal(before), "editedAt must stay at the first edit")
}

func TestEditMessage_AnotherUsersMessage_IsForbiddenAndNeverPublishes(t *testing.T) {
	store, pub := ownMessage(), &recordingEditPublisher{}
	store.msg.AuthorID = editOtherUser

	resp := patchMessage(t, memberOfTestChannel(), store, pub, testUserID, testChannelID, editMessageID, `{"content":"pisado"}`)
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusForbidden, resp.StatusCode, "only the author edits (CA2)")
	assert.Equal(t, "original", store.msg.Content)
	assert.Empty(t, pub.events)
}

func TestEditMessage_Errors(t *testing.T) {
	missingSend := authWith(domain.PermissionViewChannel)
	missingView := authWith(domain.PermissionSendMessages)
	notMember := memberOfTestChannel()
	notMember.members[testServerID+":"+testUserID] = false
	channelReadFails := memberOfTestChannel()
	channelReadFails.channelErr = errEditBackend
	memberReadFails := memberOfTestChannel()
	memberReadFails.memberErr = errEditBackend

	cases := []struct {
		name      string
		auth      *memAuth
		store     *memEditStore
		user      string
		channelID string
		messageID string
		body      string
		want      int
	}{
		{"sin X-User-Id", memberOfTestChannel(), ownMessage(), "", testChannelID, editMessageID, `{"content":"x"}`, http.StatusUnauthorized},
		{"X-User-Id inválido", memberOfTestChannel(), ownMessage(), "no-es-uuid", testChannelID, editMessageID, `{"content":"x"}`, http.StatusUnauthorized},
		{"channelId inválido", memberOfTestChannel(), ownMessage(), testUserID, "no-es-uuid", editMessageID, `{"content":"x"}`, http.StatusBadRequest},
		{"messageId inválido", memberOfTestChannel(), ownMessage(), testUserID, testChannelID, "no-es-uuid", `{"content":"x"}`, http.StatusBadRequest},
		{"canal inexistente", memberOfTestChannel(), ownMessage(), testUserID, "11111111-2222-4333-8444-555555555555", editMessageID, `{"content":"x"}`, http.StatusNotFound},
		{"no es miembro", notMember, ownMessage(), testUserID, testChannelID, editMessageID, `{"content":"x"}`, http.StatusForbidden},
		{"sin SEND_MESSAGES", missingSend, ownMessage(), testUserID, testChannelID, editMessageID, `{"content":"x"}`, http.StatusForbidden},
		{"sin VIEW_CHANNEL", missingView, ownMessage(), testUserID, testChannelID, editMessageID, `{"content":"x"}`, http.StatusForbidden},
		{"falla leyendo el canal", channelReadFails, ownMessage(), testUserID, testChannelID, editMessageID, `{"content":"x"}`, http.StatusInternalServerError},
		{"falla leyendo la membresía", memberReadFails, ownMessage(), testUserID, testChannelID, editMessageID, `{"content":"x"}`, http.StatusInternalServerError},
		{"body que no es JSON", memberOfTestChannel(), ownMessage(), testUserID, testChannelID, editMessageID, `no es json`, http.StatusBadRequest},
		{"sin content", memberOfTestChannel(), ownMessage(), testUserID, testChannelID, editMessageID, `{}`, http.StatusBadRequest},
		{"content vacío", memberOfTestChannel(), ownMessage(), testUserID, testChannelID, editMessageID, `{"content":""}`, http.StatusBadRequest},
		{"content solo espacios", memberOfTestChannel(), ownMessage(), testUserID, testChannelID, editMessageID, `{"content":"   "}`, http.StatusBadRequest},
		{"content de más de 2000 caracteres", memberOfTestChannel(), ownMessage(), testUserID, testChannelID, editMessageID, `{"content":"` + strings.Repeat("a", 2001) + `"}`, http.StatusBadRequest},
		{"body enorme", memberOfTestChannel(), ownMessage(), testUserID, testChannelID, editMessageID, `{"content":"` + strings.Repeat("a", 20<<10) + `"}`, http.StatusBadRequest},
		{"mensaje inexistente", memberOfTestChannel(), ownMessage(), testUserID, testChannelID, "11111111-0000-4000-8000-000000000999", `{"content":"x"}`, http.StatusNotFound},
		{"mensaje borrado", memberOfTestChannel(), func() *memEditStore { s := ownMessage(); s.deleted = true; return s }(), testUserID, testChannelID, editMessageID, `{"content":"x"}`, http.StatusNotFound},
		{"falla la base", memberOfTestChannel(), func() *memEditStore { s := ownMessage(); s.err = errEditBackend; return s }(), testUserID, testChannelID, editMessageID, `{"content":"x"}`, http.StatusInternalServerError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pub := &recordingEditPublisher{}

			resp := patchMessage(t, tc.auth, tc.store, pub, tc.user, tc.channelID, tc.messageID, tc.body)
			defer func() { _ = resp.Body.Close() }()

			assert.Equal(t, tc.want, resp.StatusCode)
			assert.Equal(t, "application/problem+json", resp.Header.Get("Content-Type"))
			assert.Empty(t, pub.events, "a rejected edit must not reach any client")
		})
	}
}

// Quien no puede escribir recibe 403 sin que se le mire el pedido: el store no
// se toca ni con un body inválido.
func TestEditMessage_WithoutPermission_IsForbiddenBeforeReadingTheBody(t *testing.T) {
	store := ownMessage()

	resp := patchMessage(t, authWith(domain.PermissionViewChannel), store, &recordingEditPublisher{},
		testUserID, testChannelID, editMessageID, `no es json`)
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusForbidden, resp.StatusCode, "got a body error, want 403 first: the permission must not depend on the content")
	assert.Zero(t, store.calls)
}

func TestEditMessage_PublishFailure_StillAnswersOK(t *testing.T) {
	store, pub := ownMessage(), &recordingEditPublisher{err: errEditBackend}

	resp := patchMessage(t, memberOfTestChannel(), store, pub, testUserID, testChannelID, editMessageID, `{"content":"corregido"}`)
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusOK, resp.StatusCode, "the edit is already saved, so the request went well")
	assert.Equal(t, "corregido", store.msg.Content)
}

func TestEditMessage_MutedAuthor_IsForbiddenWithItsOwnDetailAndNeverWrites(t *testing.T) {
	auth := memberOfTestChannel()
	auth.mutedUntil = inOneHour()
	store, pub := ownMessage(), &recordingEditPublisher{}

	resp := patchMessage(t, auth, store, pub, testUserID, testChannelID, editMessageID, `{"content":"corregido"}`)
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusForbidden, resp.StatusCode)
	var body struct {
		Detail string `json:"detail"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.Equal(t, "estás silenciado en este servidor: no podés editar mensajes hasta que termine el silencio", body.Detail,
		"el cliente tiene que poder decir que está silenciado, no que le falta el permiso")
	assert.Zero(t, store.calls)
	assert.Empty(t, pub.events)
	assert.Equal(t, "original", store.msg.Content)
}

func TestEditMessage_ExpiredMute_EditsNormally(t *testing.T) {
	auth := memberOfTestChannel()
	auth.mutedUntil = oneHourAgo()
	store, pub := ownMessage(), &recordingEditPublisher{}

	resp := patchMessage(t, auth, store, pub, testUserID, testChannelID, editMessageID, `{"content":"corregido"}`)
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "corregido", store.msg.Content)
	assert.Len(t, pub.events, 1)
}
