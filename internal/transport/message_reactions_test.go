package transport_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

const (
	reactionMessageID = "11111111-0000-4000-8000-000000000049"
	otherReactorID    = "bbbbbbbb-0000-4000-8000-000000000049"
	thumbsUp          = "👍"
)

// memReactionStore tiene la semántica de repository.MessageStore para un solo
// mensaje: agregar lo que ya está o quitar lo que no está no cambia nada, y
// reactionsVersion sube una vez por cambio.
type memReactionStore struct {
	mu        sync.Mutex
	msg       domain.Message
	deleted   bool
	err       error
	gotEmojis []string
}

func newReactionStore(reactions ...domain.Reaction) *memReactionStore {
	return &memReactionStore{msg: domain.Message{
		ID: reactionMessageID, ChannelID: testChannelID, ServerID: testServerID, AuthorID: otherReactorID,
		Reactions: reactions, ReactionsVersion: int64(len(reactions)),
	}}
}

func (s *memReactionStore) find(channelID, messageID string) error {
	if s.err != nil {
		return s.err
	}
	if s.deleted || s.msg.ID != messageID || s.msg.ChannelID != channelID {
		return domain.ErrMessageNotFound
	}
	return nil
}

func (s *memReactionStore) AddReaction(_ context.Context, channelID, messageID, emoji, userID string) (domain.Message, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gotEmojis = append(s.gotEmojis, emoji)
	if err := s.find(channelID, messageID); err != nil {
		return domain.Message{}, false, err
	}
	for i, r := range s.msg.Reactions {
		if r.Emoji != emoji {
			continue
		}
		if slices.Contains(r.UserIDs, userID) {
			return s.msg, false, nil
		}
		s.msg.Reactions[i].UserIDs = append(r.UserIDs, userID)
		s.msg.ReactionsVersion++
		return s.msg, true, nil
	}
	if len(s.msg.Reactions) >= domain.MaxReactionEmojis {
		return domain.Message{}, false, domain.ErrTooManyReactions
	}
	s.msg.Reactions = append(s.msg.Reactions, domain.Reaction{Emoji: emoji, UserIDs: []string{userID}})
	s.msg.ReactionsVersion++
	return s.msg, true, nil
}

func (s *memReactionStore) RemoveReaction(_ context.Context, channelID, messageID, emoji, userID string) (domain.Message, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gotEmojis = append(s.gotEmojis, emoji)
	if err := s.find(channelID, messageID); err != nil {
		return domain.Message{}, false, err
	}
	for i, r := range s.msg.Reactions {
		if r.Emoji != emoji || !slices.Contains(r.UserIDs, userID) {
			continue
		}
		r.UserIDs = slices.DeleteFunc(slices.Clone(r.UserIDs), func(u string) bool { return u == userID })
		if len(r.UserIDs) == 0 {
			s.msg.Reactions = slices.Delete(s.msg.Reactions, i, i+1)
		} else {
			s.msg.Reactions[i] = r
		}
		if len(s.msg.Reactions) == 0 {
			s.msg.Reactions = nil
		}
		s.msg.ReactionsVersion++
		return s.msg, true, nil
	}
	return s.msg, false, nil
}

type recordingReactionPublisher struct {
	mu     sync.Mutex
	events []bus.MessageReactionsUpdated
	err    error
}

func (p *recordingReactionPublisher) PublishMessageReactionsUpdated(_ context.Context, update bus.MessageReactionsUpdated, _ string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, update)
	return p.err
}

// react manda un PUT o un DELETE de una reacción con el emoji tal como lo
// escribiría un cliente: con percent-encoding en el path.
// reactionResult es la respuesta ya leída: el body se cierra dentro de react.
type reactionResult struct {
	StatusCode  int
	ContentType string
}

func react(t *testing.T, method string, auth transport.Authorization, store transport.ReactionStore, pub transport.ReactionPublisher, userID, channelID, messageID, emoji string) (reactionResult, map[string]any) {
	t.Helper()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /channels/{channelId}/messages/{messageId}/reactions/{emoji}",
		transport.AddReaction(auth, store, pub, logger))
	mux.HandleFunc("DELETE /channels/{channelId}/messages/{messageId}/reactions/{emoji}",
		transport.RemoveReaction(auth, store, pub, logger))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	req, err := http.NewRequestWithContext(context.Background(), method,
		srv.URL+"/channels/"+channelID+"/messages/"+messageID+"/reactions/"+url.PathEscape(emoji), nil)
	require.NoError(t, err)
	if userID != "" {
		req.Header.Set("X-User-Id", userID)
	}
	req.Header.Set("X-Correlation-Id", testCorrelationID)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	var body map[string]any
	if resp.Header.Get("Content-Type") == "application/json" {
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	}
	return reactionResult{StatusCode: resp.StatusCode, ContentType: resp.Header.Get("Content-Type")}, body
}

func reactor() *memAuth {
	return callerWith(domain.PermissionViewChannel | domain.PermissionAddReactions)
}

func TestAddReaction_AddsItAndTellsTheOtherInstances(t *testing.T) {
	store, pub := newReactionStore(), &recordingReactionPublisher{}

	resp, body := react(t, http.MethodPut, reactor(), store, pub, testUserID, testChannelID, reactionMessageID, thumbsUp)

	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, map[string]any{
		"messageId":        reactionMessageID,
		"reactions":        []any{map[string]any{"emoji": thumbsUp, "userIds": []any{testUserID}}},
		"reactionsVersion": float64(1),
	}, body["data"], "the response is the MessageReactions of the contract")
	require.Len(t, pub.events, 1, "the other members see the reaction live (CA1)")
	assert.Equal(t, bus.MessageReactionsUpdated{
		MessageID: reactionMessageID, ChannelID: testChannelID, ServerID: testServerID,
		Reactions:        pub.events[0].Reactions,
		ReactionsVersion: 1,
	}, pub.events[0])
	assert.Equal(t, thumbsUp, pub.events[0].Reactions[0].Emoji)
}

func TestAddReaction_EmojiArrivesDecodedFromThePath(t *testing.T) {
	for _, emoji := range []string{"👍🏽", "🧑‍💻", "🇦🇷", "❤️"} {
		t.Run(emoji, func(t *testing.T) {
			store := newReactionStore()

			resp, _ := react(t, http.MethodPut, reactor(), store, &recordingReactionPublisher{}, testUserID, testChannelID, reactionMessageID, emoji)

			require.Equal(t, http.StatusOK, resp.StatusCode)
			assert.Equal(t, []string{emoji}, store.gotEmojis, "the store gets the emoji, not its percent-encoding")
		})
	}
}

func TestAddReaction_TwiceAnswersTheSameAndDoesNotPublish(t *testing.T) {
	store := newReactionStore(domain.Reaction{Emoji: thumbsUp, UserIDs: []string{testUserID}})
	pub := &recordingReactionPublisher{}

	resp, body := react(t, http.MethodPut, reactor(), store, pub, testUserID, testChannelID, reactionMessageID, thumbsUp)

	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Empty(t, pub.events, "a double click must not tell everyone twice")
	assert.Equal(t, float64(1), body["data"].(map[string]any)["reactionsVersion"])
}

func TestRemoveReaction_TogglesTheOwnReactionOff(t *testing.T) {
	store := newReactionStore(domain.Reaction{Emoji: thumbsUp, UserIDs: []string{testUserID}})
	pub := &recordingReactionPublisher{}

	resp, body := react(t, http.MethodDelete, reactor(), store, pub, testUserID, testChannelID, reactionMessageID, thumbsUp)

	require.Equal(t, http.StatusOK, resp.StatusCode, "selecting the same emoji again takes the reaction back (CA2)")
	data := body["data"].(map[string]any)
	assert.Equal(t, []any{}, data["reactions"], "the last reaction leaves [] and not null")
	assert.Equal(t, float64(2), data["reactionsVersion"])
	require.Len(t, pub.events, 1)
	assert.NotNil(t, pub.events[0].Reactions, "the event carries [] too")
	assert.Empty(t, pub.events[0].Reactions)
}

func TestRemoveReaction_WhatWasNotThereDoesNotPublish(t *testing.T) {
	store := newReactionStore(domain.Reaction{Emoji: thumbsUp, UserIDs: []string{otherReactorID}})
	pub := &recordingReactionPublisher{}

	resp, _ := react(t, http.MethodDelete, reactor(), store, pub, testUserID, testChannelID, reactionMessageID, thumbsUp)

	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Empty(t, pub.events)
	assert.Equal(t, []string{otherReactorID}, store.msg.Reactions[0].UserIDs, "nobody can take someone else's reaction away")
}

func TestReactions_WhoCanDoWhat(t *testing.T) {
	view, add, send := domain.PermissionViewChannel, domain.PermissionAddReactions, domain.PermissionSendMessages
	cases := []struct {
		name   string
		method string
		perms  int64
		want   int
	}{
		{"reaccionar con ADD_REACTIONS (CA1)", http.MethodPut, view | add, http.StatusOK},
		{"reaccionar sin ADD_REACTIONS (CA3)", http.MethodPut, view | send, http.StatusForbidden},
		{"reaccionar sin VIEW_CHANNEL", http.MethodPut, add, http.StatusForbidden},
		{"quitar la propia sin ADD_REACTIONS", http.MethodDelete, view, http.StatusOK},
		{"quitar sin VIEW_CHANNEL", http.MethodDelete, add, http.StatusForbidden},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newReactionStore(domain.Reaction{Emoji: thumbsUp, UserIDs: []string{testUserID}})

			resp, _ := react(t, tc.method, callerWith(tc.perms), store, &recordingReactionPublisher{}, testUserID, testChannelID, reactionMessageID, thumbsUp)

			assert.Equal(t, tc.want, resp.StatusCode)
		})
	}
}

func TestReactions_NotAMemberIsForbidden(t *testing.T) {
	auth := reactor()
	auth.members[testServerID+":"+testUserID] = false

	resp, _ := react(t, http.MethodPut, auth, newReactionStore(), &recordingReactionPublisher{}, testUserID, testChannelID, reactionMessageID, thumbsUp)

	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
}

func TestReactions_SuspendedServerBlocksAddingButNotTakingBack(t *testing.T) {
	auth := reactor()
	auth.suspended = true
	store := newReactionStore(domain.Reaction{Emoji: thumbsUp, UserIDs: []string{testUserID}})

	put, _ := react(t, http.MethodPut, auth, store, &recordingReactionPublisher{}, testUserID, testChannelID, reactionMessageID, "❤️")
	del, _ := react(t, http.MethodDelete, auth, store, &recordingReactionPublisher{}, testUserID, testChannelID, reactionMessageID, thumbsUp)

	assert.Equal(t, http.StatusForbidden, put.StatusCode, "a reaction is new content, like a message")
	assert.Equal(t, http.StatusOK, del.StatusCode, "taking one's own reaction back always works")
}

func TestReactions_BadInput(t *testing.T) {
	cases := []struct {
		name      string
		userID    string
		channelID string
		messageID string
		emoji     string
		want      int
	}{
		{"sin X-User-Id", "", testChannelID, reactionMessageID, thumbsUp, http.StatusUnauthorized},
		{"canal que no es UUID", testUserID, "general", reactionMessageID, thumbsUp, http.StatusBadRequest},
		{"mensaje que no es UUID", testUserID, testChannelID, "42", thumbsUp, http.StatusBadRequest},
		{"texto en lugar de emoji", testUserID, testChannelID, reactionMessageID, "ok", http.StatusBadRequest},
		{"dos emojis", testUserID, testChannelID, reactionMessageID, "👍👍", http.StatusBadRequest},
		{"canal inexistente", testUserID, "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a99", reactionMessageID, thumbsUp, http.StatusNotFound},
		{"mensaje inexistente", testUserID, testChannelID, "11111111-0000-4000-8000-000000000999", thumbsUp, http.StatusNotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pub := &recordingReactionPublisher{}

			resp, _ := react(t, http.MethodPut, reactor(), newReactionStore(), pub, tc.userID, tc.channelID, tc.messageID, tc.emoji)

			assert.Equal(t, tc.want, resp.StatusCode)
			assert.Equal(t, "application/problem+json", resp.ContentType, "every error leaves as RFC 7807")
			assert.Empty(t, pub.events)
		})
	}
}

func TestReactions_ForbiddenComesBeforeTheEmojiCheck(t *testing.T) {
	resp, _ := react(t, http.MethodPut, callerWith(domain.PermissionViewChannel), newReactionStore(), &recordingReactionPublisher{},
		testUserID, testChannelID, reactionMessageID, "no es un emoji")

	assert.Equal(t, http.StatusForbidden, resp.StatusCode, "a 403 must never depend on what the emoji is")
}

func TestReactions_DeletedMessageIsNotFound(t *testing.T) {
	store := newReactionStore()
	store.deleted = true

	resp, _ := react(t, http.MethodPut, reactor(), store, &recordingReactionPublisher{}, testUserID, testChannelID, reactionMessageID, thumbsUp)

	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func TestAddReaction_NewEmojiOverTheLimitIsAConflict(t *testing.T) {
	store := newReactionStore()
	for i := range domain.MaxReactionEmojis {
		store.msg.Reactions = append(store.msg.Reactions, domain.Reaction{Emoji: string(rune(0x1F600 + i)), UserIDs: []string{otherReactorID}})
	}

	resp, _ := react(t, http.MethodPut, reactor(), store, &recordingReactionPublisher{}, testUserID, testChannelID, reactionMessageID, thumbsUp)

	assert.Equal(t, http.StatusConflict, resp.StatusCode)
}

func TestReactions_StoreFailureIsAnInternalError(t *testing.T) {
	store := newReactionStore()
	store.err = errors.New("mongo down")

	resp, _ := react(t, http.MethodPut, reactor(), store, &recordingReactionPublisher{}, testUserID, testChannelID, reactionMessageID, thumbsUp)

	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}

func TestReactions_ProjectionFailuresAreInternalErrors(t *testing.T) {
	cases := map[string]func(*memAuth){
		"canal":      func(a *memAuth) { a.channelErr = errors.New("mongo down") },
		"membresía":  func(a *memAuth) { a.memberErr = errors.New("mongo down") },
		"suspensión": func(a *memAuth) { a.suspendErr = errors.New("mongo down") },
	}
	for name, breakIt := range cases {
		t.Run(name, func(t *testing.T) {
			auth := reactor()
			breakIt(auth)

			resp, _ := react(t, http.MethodPut, auth, newReactionStore(), &recordingReactionPublisher{}, testUserID, testChannelID, reactionMessageID, thumbsUp)

			assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
		})
	}
}

func TestReactions_PublishFailureStillAnswers(t *testing.T) {
	store := newReactionStore()
	pub := &recordingReactionPublisher{err: errors.New("broker down")}

	resp, _ := react(t, http.MethodPut, reactor(), store, pub, testUserID, testChannelID, reactionMessageID, thumbsUp)

	assert.Equal(t, http.StatusOK, resp.StatusCode, "the reaction is already saved: whoever misses the frame sees it on reload")
	assert.Len(t, store.msg.Reactions, 1)
}

func TestMessages_HistoryCarriesTheReactions(t *testing.T) {
	withReaction := testMessage("hola")
	withReaction.Reactions = []domain.Reaction{{Emoji: thumbsUp, UserIDs: []string{otherReactorID}}}
	withReaction.ReactionsVersion = 4
	without := testMessage("chau")
	without.ID = "11111111-0000-4000-8000-000000000002"
	srv := historyServer(memberOfTestChannel(), &memHistoryStore{history: []domain.Message{withReaction, without}})
	t.Cleanup(srv.Close)

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages", testUserID)
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	var body struct {
		Data []map[string]any `json:"data"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Len(t, body.Data, 2)
	assert.Equal(t, []any{map[string]any{"emoji": thumbsUp, "userIds": []any{otherReactorID}}}, body.Data[0]["reactions"])
	assert.Equal(t, float64(4), body.Data[0]["reactionsVersion"])
	assert.Equal(t, []any{}, body.Data[1]["reactions"], "a message without reactions has [] and not null")
	assert.Equal(t, float64(0), body.Data[1]["reactionsVersion"])
}
