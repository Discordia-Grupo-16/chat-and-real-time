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

// memHistoryStore implementa transport.MessageHistoryStore en memoria.
type memHistoryStore struct {
	history []domain.Message
	hasMore bool
	after   []domain.Message
	err     error
}

func (s *memHistoryStore) GetHistory(_ context.Context, _ string, _ *string, _ int) ([]domain.Message, bool, error) {
	return s.history, s.hasMore, s.err
}

func (s *memHistoryStore) GetAfter(_ context.Context, _, _ string) ([]domain.Message, error) {
	return s.after, s.err
}

// historyServer levanta un httptest.Server con el handler Messages registrado
// en la ruta que usa el chat service (sin prefijo /api/v1, que el gateway ya strippeó).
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
		Messages []struct {
			MessageID string `json:"messageId"`
			Content   string `json:"content"`
		} `json:"messages"`
		HasMore bool `json:"hasMore"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.False(t, body.HasMore)
	require.Len(t, body.Messages, 1)
	assert.Equal(t, "hola", body.Messages[0].Content)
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
	store := &memHistoryStore{after: []domain.Message{testMessage("perdido")}}
	srv := historyServer(memberOfTestChannel(), store)
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages?after=some-id", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	var body struct {
		Messages []struct {
			Content string `json:"content"`
		} `json:"messages"`
		HasMore bool `json:"hasMore"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.False(t, body.HasMore, "after siempre devuelve hasMore=false")
	require.Len(t, body.Messages, 1)
	assert.Equal(t, "perdido", body.Messages[0].Content)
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
