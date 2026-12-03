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

// memSearchStore implements transport.MessageSearchStore in memory.
type memSearchStore struct {
	results []domain.Message
	hasMore bool
	err     error
	missing bool // simulates ErrBeforeAnchorNotFound

	calledChannelIDs []string
	calledQuery      string
	calledAuthorID   string
	calledBeforeID   *string
	calledLimit      int
}

func (s *memSearchStore) Search(_ context.Context, channelIDs []string, query, authorID string, beforeID *string, limit int) ([]domain.Message, bool, error) {
	s.calledChannelIDs = channelIDs
	s.calledQuery = query
	s.calledAuthorID = authorID
	s.calledBeforeID = beforeID
	s.calledLimit = limit
	if s.missing {
		return nil, false, domain.ErrBeforeAnchorNotFound
	}
	return s.results, s.hasMore, s.err
}

// memChannels implements transport.SearchChannelReader in memory.
type memChannels struct {
	channels []domain.Channel
	err      error
}

func (c *memChannels) TextChannels(_ context.Context, _ []string) ([]domain.Channel, error) {
	return c.channels, c.err
}

func serverChannels() *memChannels {
	return &memChannels{channels: []domain.Channel{
		{ID: testChannelID, ServerID: testServerID, Name: "general", Type: domain.ChannelTypeText},
	}}
}

func searchServer(auth transport.SearchAuth, channels transport.SearchChannelReader, store transport.MessageSearchStore) *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /servers/{serverId}/messages/search", transport.SearchMessages(auth, channels, store, discardLogger()))
	return httptest.NewServer(mux)
}

func searchMessages(t *testing.T, rawURL, userID string) *http.Response {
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

func searchResult(content string) domain.Message {
	return domain.Message{
		ID:              "22222222-0000-4000-8000-000000000001",
		ChannelID:       testChannelID,
		ServerID:        testServerID,
		AuthorID:        testUserID,
		Content:         content,
		CreatedAt:       time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC),
		ClientMessageID: "cccccccc-0000-4000-8000-000000000002",
	}
}

func TestSearchMessages_HappyPath_ReturnsResults(t *testing.T) {
	store := &memSearchStore{results: []domain.Message{searchResult("hello world")}}
	srv := searchServer(memberOfTestChannel(), serverChannels(), store)
	defer srv.Close()

	resp := searchMessages(t, srv.URL+"/servers/"+testServerID+"/messages/search?q=hello", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	var body struct {
		Data []struct {
			Content string `json:"content"`
		} `json:"data"`
		HasMore bool `json:"hasMore"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Len(t, body.Data, 1)
	assert.Equal(t, "hello world", body.Data[0].Content)
	assert.False(t, body.HasMore)
}

func TestSearchMessages_AuthorFilter_PassedThrough(t *testing.T) {
	const authorUUID = "a3d5f8e2-9b0c-4f4e-b1a7-5d2c8e6f3b44"
	store := &memSearchStore{results: []domain.Message{searchResult("by author")}}
	srv := searchServer(memberOfTestChannel(), serverChannels(), store)
	defer srv.Close()

	resp := searchMessages(t, srv.URL+"/servers/"+testServerID+"/messages/search?authorId="+authorUUID, testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, authorUUID, store.calledAuthorID)
	assert.Equal(t, "", store.calledQuery)
}

func TestSearchMessages_NoFilters_IsBadRequest(t *testing.T) {
	srv := searchServer(memberOfTestChannel(), serverChannels(), &memSearchStore{})
	defer srv.Close()

	resp := searchMessages(t, srv.URL+"/servers/"+testServerID+"/messages/search", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestSearchMessages_QueryAndAuthorId_BothPassedThrough(t *testing.T) {
	const authorUUID = "a3d5f8e2-9b0c-4f4e-b1a7-5d2c8e6f3b44"
	store := &memSearchStore{results: []domain.Message{searchResult("hola")}}
	srv := searchServer(memberOfTestChannel(), serverChannels(), store)
	defer srv.Close()

	resp := searchMessages(t, srv.URL+"/servers/"+testServerID+"/messages/search?q=hola&authorId="+authorUUID, testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "hola", store.calledQuery)
	assert.Equal(t, authorUUID, store.calledAuthorID)
}

func TestSearchMessages_NoChannels_ReturnsEmpty(t *testing.T) {
	store := &memSearchStore{}
	srv := searchServer(memberOfTestChannel(), &memChannels{}, store)
	defer srv.Close()

	resp := searchMessages(t, srv.URL+"/servers/"+testServerID+"/messages/search?q=anything", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	var body struct {
		Data    []any `json:"data"`
		HasMore bool  `json:"hasMore"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.Empty(t, body.Data)
}

func TestSearchMessages_BeforeAnchorMissing_IsNotFound(t *testing.T) {
	store := &memSearchStore{missing: true}
	srv := searchServer(memberOfTestChannel(), serverChannels(), store)
	defer srv.Close()

	resp := searchMessages(t, srv.URL+"/servers/"+testServerID+"/messages/search?q=hi&before=11111111-0000-4000-8000-000000000001", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func TestSearchMessages_NotMember_IsForbidden(t *testing.T) {
	notMember := memberOfTestChannel()
	notMember.members = map[string]bool{}
	srv := searchServer(notMember, serverChannels(), &memSearchStore{})
	defer srv.Close()

	resp := searchMessages(t, srv.URL+"/servers/"+testServerID+"/messages/search?q=hi", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
}

func TestSearchMessages_NoViewChannel_IsForbidden(t *testing.T) {
	noView := memberOfTestChannel()
	noView.permissions = map[string]int64{testServerID + ":" + testUserID: domain.PermissionSendMessages}
	srv := searchServer(noView, serverChannels(), &memSearchStore{})
	defer srv.Close()

	resp := searchMessages(t, srv.URL+"/servers/"+testServerID+"/messages/search?q=hi", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
}

func TestSearchMessages_MissingUserID_IsUnauthorized(t *testing.T) {
	srv := searchServer(memberOfTestChannel(), serverChannels(), &memSearchStore{})
	defer srv.Close()

	resp := searchMessages(t, srv.URL+"/servers/"+testServerID+"/messages/search?q=hi", "")
	defer resp.Body.Close()

	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
}

func TestSearchMessages_StoreError_IsInternal(t *testing.T) {
	store := &memSearchStore{err: errors.New("mongo down")}
	srv := searchServer(memberOfTestChannel(), serverChannels(), store)
	defer srv.Close()

	resp := searchMessages(t, srv.URL+"/servers/"+testServerID+"/messages/search?q=hi", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}

func TestSearchMessages_HasMore_ReturnsTrue(t *testing.T) {
	store := &memSearchStore{results: []domain.Message{searchResult("a"), searchResult("b")}, hasMore: true}
	srv := searchServer(memberOfTestChannel(), serverChannels(), store)
	defer srv.Close()

	resp := searchMessages(t, srv.URL+"/servers/"+testServerID+"/messages/search?q=a&limit=2", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	var body struct {
		HasMore bool `json:"hasMore"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.True(t, body.HasMore)
	assert.Equal(t, 2, store.calledLimit)
}

func TestSearchMessages_InvalidAuthorId_IsBadRequest(t *testing.T) {
	srv := searchServer(memberOfTestChannel(), serverChannels(), &memSearchStore{})
	defer srv.Close()

	resp := searchMessages(t, srv.URL+"/servers/"+testServerID+"/messages/search?authorId=not-a-uuid", testUserID)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}
