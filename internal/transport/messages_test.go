package transport_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

// memHistoryStore implements transport.MessageHistoryStore in memory.
type memHistoryStore struct {
	history       []domain.Message
	hasMore       bool
	after         []domain.Message
	afterHasMore  bool
	afterMissing  bool // simulates ErrAfterAnchorNotFound
	beforeMissing bool // simulates ErrBeforeAnchorNotFound
	err           error
}

func (s *memHistoryStore) GetHistory(_ context.Context, _ string, beforeID *string, _ int) ([]domain.Message, bool, error) {
	if beforeID != nil && s.beforeMissing {
		return nil, false, domain.ErrBeforeAnchorNotFound
	}
	return s.history, s.hasMore, s.err
}

func (s *memHistoryStore) GetAfter(_ context.Context, _, _ string) ([]domain.Message, bool, error) {
	if s.afterMissing {
		return nil, false, domain.ErrAfterAnchorNotFound
	}
	return s.after, s.afterHasMore, s.err
}

// recordingHistoryStore wraps memHistoryStore and captures the args passed to GetHistory.
type recordingHistoryStore struct {
	memHistoryStore
	calledWithBeforeID *string
	calledWithLimit    int
}

func (s *recordingHistoryStore) GetHistory(ctx context.Context, channelID string, beforeID *string, limit int) ([]domain.Message, bool, error) {
	s.calledWithBeforeID = beforeID
	s.calledWithLimit = limit
	return s.memHistoryStore.GetHistory(ctx, channelID, beforeID, limit)
}

func (s *recordingHistoryStore) GetAfter(ctx context.Context, channelID, afterID string) ([]domain.Message, bool, error) {
	return s.memHistoryStore.GetAfter(ctx, channelID, afterID)
}

// historyServer spins up an httptest.Server with the Messages handler registered.
func historyServer(auth transport.Authorization, store transport.MessageHistoryStore) *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /channels/{channelId}/messages", transport.Messages(auth, store, discardLogger()))
	return httptest.NewServer(mux)
}

func getMessages(t *testing.T, rawURL, userID string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, rawURL, nil)
	require.NoError(t, err)
	if userID != "" {
		req.Header.Set("X-User-Id", userID)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	return resp
}

func testMessage(content string) domain.Message {
	return domain.Message{
		ID:              "11111111-0000-4000-8000-000000000001",
		ChannelID:       testChannelID,
		ServerID:        testServerID,
		AuthorID:        testUserID,
		Content:         content,
		CreatedAt:       time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC),
		ClientMessageID: "cccccccc-0000-4000-8000-000000000001",
	}
}

func TestMessages_HappyPath_ReturnsHistory(t *testing.T) {
	store := &memHistoryStore{history: []domain.Message{testMessage("hola")}, hasMore: false}
	srv := historyServer(memberOfTestChannel(), store)
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	var body struct {
		Data []struct {
			MessageID string `json:"messageId"`
			Content   string `json:"content"`
		} `json:"data"`
		HasMore bool `json:"hasMore"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.False(t, body.HasMore)
	require.Len(t, body.Data, 1)
	assert.Equal(t, "hola", body.Data[0].Content)
}

func TestMessages_WithoutViewChannel_IsForbidden(t *testing.T) {
	// El CA3 de SCRUM-61 del lado del historial: esconder el canal en la
	// pantalla evita el error, no la lectura. Sin este chequeo, un miembro sin
	// VIEW_CHANNEL se trae todo el historial llamando al endpoint a mano.
	cannotView := memberOfTestChannel()
	cannotView.permissions = map[string]int64{
		testServerID + ":" + testUserID: domain.PermissionSendMessages,
	}
	store := &memHistoryStore{history: []domain.Message{testMessage("secreto")}}
	srv := historyServer(cannotView, store)
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
}

func TestMessages_WithoutAnyPermission_IsForbidden(t *testing.T) {
	// Un miembro al que todavía no le llegó ningún permissions-changed tiene
	// bitmask 0. Es "sin permisos", no "sin opinión", igual que en la
	// proyección: no alcanza con ser miembro activo.
	noBitmask := memberOfTestChannel()
	noBitmask.permissions = nil
	srv := historyServer(noBitmask, &memHistoryStore{})
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
}

func TestMessages_HasMore_IsForwardedToClient(t *testing.T) {
	store := &memHistoryStore{history: []domain.Message{testMessage("hola")}, hasMore: true}
	srv := historyServer(memberOfTestChannel(), store)
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages", testUserID)
	defer resp.Body.Close()

	var body struct {
		HasMore bool `json:"hasMore"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.True(t, body.HasMore)
}

func TestMessages_WithAfterParam_ReturnsResyncMessages(t *testing.T) {
	afterID := "22222222-0000-4000-8000-000000000002"
	store := &memHistoryStore{after: []domain.Message{testMessage("perdido")}}
	srv := historyServer(memberOfTestChannel(), store)
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages?after="+afterID, testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	var body struct {
		Data []struct {
			Content string `json:"content"`
		} `json:"data"`
		HasMore bool `json:"hasMore"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.False(t, body.HasMore)
	require.Len(t, body.Data, 1)
	assert.Equal(t, "perdido", body.Data[0].Content)
}

func TestMessages_AfterHasMore_IsForwarded(t *testing.T) {
	afterID := "22222222-0000-4000-8000-000000000002"
	store := &memHistoryStore{after: []domain.Message{testMessage("perdido")}, afterHasMore: true}
	srv := historyServer(memberOfTestChannel(), store)
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages?after="+afterID, testUserID)
	defer resp.Body.Close()

	var body struct {
		HasMore bool `json:"hasMore"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.True(t, body.HasMore, "hasMore from GetAfter must be forwarded to the client")
}

func TestMessages_AfterUnknownAnchor_ReturnsNotFound(t *testing.T) {
	afterID := "22222222-0000-4000-8000-000000000002"
	store := &memHistoryStore{afterMissing: true}
	srv := historyServer(memberOfTestChannel(), store)
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages?after="+afterID, testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func TestMessages_BeforeUnknownAnchor_ReturnsNotFound(t *testing.T) {
	beforeID := "11111111-0000-4000-8000-000000000001"
	store := &memHistoryStore{beforeMissing: true}
	srv := historyServer(memberOfTestChannel(), store)
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages?before="+beforeID, testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func TestMessages_InvalidAfterUUID_ReturnsBadRequest(t *testing.T) {
	store := &memHistoryStore{}
	srv := historyServer(memberOfTestChannel(), store)
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages?after=not-a-uuid", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestMessages_InvalidBeforeUUID_ReturnsBadRequest(t *testing.T) {
	store := &memHistoryStore{}
	srv := historyServer(memberOfTestChannel(), store)
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages?before=not-a-uuid", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestMessages_InvalidLimit_ReturnsBadRequest(t *testing.T) {
	store := &memHistoryStore{}
	srv := historyServer(memberOfTestChannel(), store)
	defer srv.Close()

	for _, bad := range []string{"abc", "-1", "0"} {
		resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages?limit="+bad, testUserID)
		resp.Body.Close()
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "limit=%s should be 400", bad)
	}
}

func TestMessages_LimitExceedsMax_ReturnsBadRequest(t *testing.T) {
	srv := historyServer(memberOfTestChannel(), &memHistoryStore{})
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages?limit=101", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestMessages_BeforeAndAfterTogether_ReturnsBadRequest(t *testing.T) {
	beforeID := "11111111-0000-4000-8000-000000000001"
	afterID := "22222222-0000-4000-8000-000000000002"
	srv := historyServer(memberOfTestChannel(), &memHistoryStore{})
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages?before="+beforeID+"&after="+afterID, testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestMessages_BeforeIDPassedToStore(t *testing.T) {
	beforeID := "11111111-0000-4000-8000-000000000001"
	rec := &recordingHistoryStore{memHistoryStore: memHistoryStore{history: []domain.Message{testMessage("hola")}}}
	srv := historyServer(memberOfTestChannel(), rec)
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages?before="+beforeID, testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	require.NotNil(t, rec.calledWithBeforeID)
	assert.Equal(t, beforeID, *rec.calledWithBeforeID)
}

func TestMessages_MissingUserID_ReturnsUnauthorized(t *testing.T) {
	srv := historyServer(memberOfTestChannel(), &memHistoryStore{})
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages", "")
	defer resp.Body.Close()

	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
}

func TestMessages_InvalidUserID_ReturnsUnauthorized(t *testing.T) {
	srv := historyServer(memberOfTestChannel(), &memHistoryStore{})
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages", "not-a-uuid")
	defer resp.Body.Close()

	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
}

func TestMessages_ChannelNotFound_ReturnsNotFound(t *testing.T) {
	srv := historyServer(memberOfTestChannel(), &memHistoryStore{})
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/11111111-2222-4333-8444-555555555555/messages", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func TestMessages_NotMember_ReturnsForbidden(t *testing.T) {
	auth := memberOfTestChannel()
	auth.members = nil
	srv := historyServer(auth, &memHistoryStore{})
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
}

func TestMessages_StoreFails_ReturnsInternalError(t *testing.T) {
	srv := historyServer(memberOfTestChannel(), &memHistoryStore{err: errors.New("mongo down")})
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}

func TestMessages_ChannelReadFails_ReturnsInternalError(t *testing.T) {
	auth := memberOfTestChannel()
	auth.channelErr = errors.New("mongo down")
	srv := historyServer(auth, &memHistoryStore{})
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}

// El cliente distingue un mensaje editado por la presencia de editedAt, así que
// el campo tiene que viajar siempre: null si nunca se editó y la fecha si sí.
func TestMessages_ReturnsEditedAtOrNull(t *testing.T) {
	edited := testMessage("corregido")
	at := time.Date(2026, 11, 9, 15, 30, 0, 123_000_000, time.UTC)
	edited.EditedAt = &at
	pristine := testMessage("original")
	pristine.ID = "11111111-0000-4000-8000-000000000002"
	store := &memHistoryStore{history: []domain.Message{edited, pristine}}
	srv := historyServer(memberOfTestChannel(), store)
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages", testUserID)
	defer resp.Body.Close()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	var body struct {
		Data []map[string]any `json:"data"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Len(t, body.Data, 2)
	assert.Equal(t, "2026-11-09T15:30:00.123Z", body.Data[0]["editedAt"])
	editedAtField, present := body.Data[1]["editedAt"]
	assert.True(t, present, "editedAt has to be there even when the message was never edited")
	assert.Nil(t, editedAtField)
}
