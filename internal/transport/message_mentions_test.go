package transport_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

const (
	userB    = "bbbbbbbb-0000-4000-8000-0000000000b1"
	userC    = "cccccccc-0000-4000-8000-0000000000c1"
	roleMods = "dddddddd-0000-4000-8000-0000000000d1"

	canMention = domain.PermissionViewChannel | domain.PermissionSendMessages | domain.PermissionMentionEveryone
)

// memMentions es un transport.MentionResolver en memoria: los usuarios que
// ve el canal y los miembros de cada rol. Anota con qué se lo llamó.
type memMentions struct {
	mu       sync.Mutex
	visible  map[string]bool
	roles    map[string][]string
	err      error
	calls    int
	lastUser []string
	lastRole []string
}

func (m *memMentions) MentionTargets(_ context.Context, _ string, userIDs, roleIDs []string) (map[string]bool, []string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	m.lastUser, m.lastRole = userIDs, roleIDs
	if m.err != nil {
		return nil, nil, m.err
	}
	visible := map[string]bool{}
	for _, id := range userIDs {
		if m.visible[id] {
			visible[id] = true
		}
	}
	members := []string{}
	for _, role := range roleIDs {
		members = append(members, m.roles[role]...)
	}
	return visible, members, nil
}

func serverWithMembers() *memMentions {
	return &memMentions{
		visible: map[string]bool{userB: true, userC: true, testUserID: true},
		roles:   map[string][]string{roleMods: {userB, testUserID}},
	}
}

func authorWith(permissions int64) *memAuth {
	a := memberOfTestChannel()
	a.permissions[testServerID+":"+testUserID] = permissions
	return a
}

func mark(id string) string     { return "<@" + id + ">" }
func roleMark(id string) string { return "<@&" + id + ">" }

type sendResult struct {
	reply  *recordingReplier
	store  *memStore
	memBus *pubsubtest.Bus
}

func sendWith(t *testing.T, auth *memAuth, resolver transport.MentionResolver, content string) sendResult {
	t.Helper()
	store := newMemStore()
	memBus := pubsubtest.New()
	var opts []transport.MessageSendOption
	if resolver != nil {
		opts = append(opts, transport.WithMentions(resolver))
	}
	handler := transport.NewMessageSendHandler(auth, store, bus.NewPublisher(memBus), discardLogger(), opts...)
	reply := &recordingReplier{}
	handler.HandleMessageSend(context.Background(), reply, testUserID, sendFrame(content), testCorrelationID)
	return sendResult{reply: reply, store: store, memBus: memBus}
}

func (r sendResult) sentEvent(t *testing.T) bus.MessageSent {
	t.Helper()
	events := r.memBus.PublishedOf(bus.EventMessageSent)
	require.Len(t, events, 1)
	var data bus.MessageSent
	require.NoError(t, events[0].UnmarshalData(&data))
	return data
}

func TestMessageSend_MentionUser_IsStoredAckedAndPublishedWithWhoToNotify(t *testing.T) { // CA1
	res := sendWith(t, authorWith(canMention), serverWithMembers(), "hola "+mark(userB))

	stored := res.store.all()
	require.Len(t, stored, 1)
	assert.Equal(t, "hola "+mark(userB), stored[0].Content, "the content is stored as the client wrote it")
	assert.Equal(t, []string{userB}, stored[0].Mentions.UserIDs)

	require.Len(t, res.reply.acks, 1)
	assert.Equal(t, []string{userB}, res.reply.acks[0].Mentions.UserIDs, "the sender sees what was resolved")

	data := res.sentEvent(t)
	assert.Equal(t, []string{userB}, data.Mentions.UserIDs)
	assert.Equal(t, []string{userB}, data.MentionedUserIDs)
	assert.False(t, data.Mentions.Everyone)
}

func TestMessageSend_Everyone_WithPermissionIsFlaggedAndNobodyIsListed(t *testing.T) { // CA3
	res := sendWith(t, authorWith(canMention), serverWithMembers(), "atención @everyone")

	data := res.sentEvent(t)
	assert.True(t, data.Mentions.Everyone)
	assert.NotNil(t, data.MentionedUserIDs)
	assert.Empty(t, data.MentionedUserIDs, "@everyone goes out by Broadcast, so the event does not grow with the server")
	assert.True(t, res.store.all()[0].Mentions.Everyone)
}

func TestMessageSend_RoleAndEveryone_WithoutPermissionStayAsText(t *testing.T) { // CA4
	resolver := serverWithMembers()
	content := "@everyone " + roleMark(roleMods) + " " + mark(userB)

	res := sendWith(t, authorWith(domain.PermissionViewChannel|domain.PermissionSendMessages), resolver, content)

	require.Empty(t, res.reply.errors, "it is not an error: the message goes out")
	stored := res.store.all()
	require.Len(t, stored, 1)
	assert.Equal(t, content, stored[0].Content, "the marks stay in the text")
	assert.False(t, stored[0].Mentions.Everyone)
	assert.Empty(t, stored[0].Mentions.RoleIDs)
	assert.Equal(t, []string{userB}, stored[0].Mentions.UserIDs, "mentioning a user needs no permission")
	assert.Empty(t, resolver.lastRole, "without the bit nobody looks up the role members")
	assert.Equal(t, []string{userB}, res.sentEvent(t).MentionedUserIDs)
}

func TestMessageSend_Role_NotifiesItsMembersExceptTheAuthor(t *testing.T) { // CA2
	res := sendWith(t, authorWith(canMention), serverWithMembers(), "equipo "+roleMark(roleMods))

	data := res.sentEvent(t)
	assert.Equal(t, []string{roleMods}, data.Mentions.RoleIDs)
	assert.Equal(t, []string{userB}, data.MentionedUserIDs, "the author has the role and is not notified of their own message")
}

func TestMessageSend_RoleAndUser_AreNotifiedOnce(t *testing.T) {
	res := sendWith(t, authorWith(canMention), serverWithMembers(), mark(userB)+" "+roleMark(roleMods))

	assert.Equal(t, []string{userB}, res.sentEvent(t).MentionedUserIDs)
}

func TestMessageSend_MentioningYourself_DoesNotNotifyYou(t *testing.T) {
	res := sendWith(t, authorWith(canMention), serverWithMembers(), mark(testUserID))

	assert.Empty(t, res.sentEvent(t).MentionedUserIDs)
}

func TestMessageSend_UserWhoCannotSeeTheChannel_StaysAsText(t *testing.T) {
	resolver := &memMentions{visible: map[string]bool{}}

	res := sendWith(t, authorWith(canMention), resolver, mark(userB))

	require.Empty(t, res.reply.errors)
	assert.Empty(t, res.store.all()[0].Mentions.UserIDs)
	assert.Empty(t, res.sentEvent(t).MentionedUserIDs)
}

func manyUsers(n int) string {
	var parts []string
	for i := 0; i < n; i++ {
		parts = append(parts, mark(uuid.NewString()))
	}
	return strings.Join(parts, " ")
}

func manyRoles(n int) string {
	var parts []string
	for i := 0; i < n; i++ {
		parts = append(parts, roleMark(uuid.NewString()))
	}
	return strings.Join(parts, " ")
}

func TestMessageSend_TooManyMentions_IsRejectedWithoutStoringOrPublishing(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{"21 usuarios", manyUsers(21)},
		{"6 roles", manyRoles(6)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resolver := serverWithMembers()

			res := sendWith(t, authorWith(canMention), resolver, tc.content)

			assert.Equal(t, []string{realtime.ErrorCodeTooManyMentions + "|" + testCorrelationID}, res.reply.errors)
			assert.Empty(t, res.reply.acks)
			assert.Empty(t, res.store.all(), "a rejected message is not saved")
			assert.Empty(t, res.memBus.PublishedOf(bus.EventMessageSent))
			assert.Zero(t, resolver.calls, "the cap is checked on the text, before going to the projection")
		})
	}
}

func TestMessageSend_TheCapsAreOnDistinctMarks(t *testing.T) {
	res := sendWith(t, authorWith(canMention), serverWithMembers(), manyUsers(19)+" "+strings.Repeat(mark(userB)+" ", 30))

	assert.Empty(t, res.reply.errors, "19 + 1 = 20 distinct users is the limit: repeating one does not add up")
	assert.Len(t, res.store.all(), 1)
}

func TestMessageSend_ResolverFails_RepliesInternalErrorAndStoresNothing(t *testing.T) {
	resolver := serverWithMembers()
	resolver.err = errors.New("mongo down")

	res := sendWith(t, authorWith(canMention), resolver, mark(userB))

	assert.Equal(t, []string{realtime.ErrorCodeInternal + "|" + testCorrelationID}, res.reply.errors)
	assert.Empty(t, res.store.all())
	assert.Empty(t, res.memBus.PublishedOf(bus.EventMessageSent))
}

func TestMessageSend_WithoutMentionsOption_MentionsAreOff(t *testing.T) {
	res := sendWith(t, authorWith(canMention), nil, "@everyone "+mark(userB))

	require.Empty(t, res.reply.errors)
	assert.Equal(t, domain.NoMentions(), res.store.all()[0].Mentions)
	assert.Empty(t, res.sentEvent(t).MentionedUserIDs)
}

func TestMessageSend_PlainMessage_CarriesEmptyListsNeverNull(t *testing.T) {
	res := sendWith(t, authorWith(canMention), serverWithMembers(), "hola")

	data := res.sentEvent(t)
	raw, err := json.Marshal(data)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"mentions":{"userIds":[],"roleIds":[],"everyone":false}`)
	assert.Contains(t, string(raw), `"mentionedUserIds":[]`)
	require.Len(t, res.reply.acks, 1)
	ack, err := json.Marshal(res.reply.acks[0])
	require.NoError(t, err)
	assert.Contains(t, string(ack), `"mentions":{"userIds":[],"roleIds":[],"everyone":false}`)
}

func TestMessageSend_ResendAcksTheOriginalMentionsAndDoesNotPublishAgain(t *testing.T) {
	store := newMemStore()
	memBus := pubsubtest.New()
	handler := transport.NewMessageSendHandler(authorWith(canMention), store, bus.NewPublisher(memBus), discardLogger(),
		transport.WithMentions(serverWithMembers()))

	first, retry := &recordingReplier{}, &recordingReplier{}
	handler.HandleMessageSend(context.Background(), first, testUserID, sendFrame(mark(userB)), testCorrelationID)
	handler.HandleMessageSend(context.Background(), retry, testUserID, sendFrame(mark(userB)), uuid.NewString())

	require.Len(t, retry.acks, 1)
	assert.Equal(t, first.acks[0], retry.acks[0], "the ack of a resend is the original's, with its mentions")
	assert.Len(t, memBus.PublishedOf(bus.EventMessageSent), 1, "a resend must not notify again")
}

// --- Edición ---

type editResult struct {
	resp  *http.Response
	store *memEditStore
	pub   *recordingEditPublisher
}

func editWith(t *testing.T, auth *memAuth, resolver transport.MentionResolver, content string) editResult {
	t.Helper()
	store, pub := ownMessage(), &recordingEditPublisher{}
	var opts []transport.EditOption
	if resolver != nil {
		opts = append(opts, transport.WithEditMentions(resolver))
	}
	body, err := json.Marshal(map[string]string{"content": content})
	require.NoError(t, err)
	// patchMessage cierra el body en t.Cleanup, y quien llama a editWith lo lee.
	resp := patchMessage(t, auth, store, pub, testUserID, testChannelID, editMessageID, string(body), opts...) //nolint:bodyclose
	return editResult{resp: resp, store: store, pub: pub}
}

func TestEditMessage_AddingAMention_RecalculatesAndPublishesTheMentionsButNotWhoToNotify(t *testing.T) {
	res := editWith(t, authorWith(canMention), serverWithMembers(), "ahora con "+mark(userB))

	require.Equal(t, http.StatusOK, res.resp.StatusCode)
	var body struct {
		Data struct {
			Mentions realtime.Mentions `json:"mentions"`
		} `json:"data"`
	}
	require.NoError(t, json.NewDecoder(res.resp.Body).Decode(&body))
	assert.Equal(t, []string{userB}, body.Data.Mentions.UserIDs)

	assert.Equal(t, []string{userB}, res.store.msg.Mentions.UserIDs)
	require.Len(t, res.pub.events, 1)
	assert.Equal(t, []string{userB}, res.pub.events[0].Mentions.UserIDs,
		"the frame carries mentions so the clients re-highlight; editing never notifies, so there is no list of who")
}

func TestEditMessage_RemovingTheMark_EmptiesTheMentions(t *testing.T) {
	store, pub := ownMessage(), &recordingEditPublisher{}
	store.msg.Content = "hola " + mark(userB)
	store.msg.Mentions = domain.Mentions{UserIDs: []string{userB}, RoleIDs: []string{}}
	body, err := json.Marshal(map[string]string{"content": "hola"})
	require.NoError(t, err)

	resp := patchMessage(t, authorWith(canMention), store, pub, testUserID, testChannelID, editMessageID, string(body),
		transport.WithEditMentions(serverWithMembers()))
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Empty(t, store.msg.Mentions.UserIDs, "the mention is gone with the mark, so it stops counting")
	assert.Empty(t, pub.events[0].Mentions.UserIDs)
}

func TestEditMessage_UsesThePermissionsTheAuthorHasNow(t *testing.T) {
	res := editWith(t, authorWith(domain.PermissionViewChannel|domain.PermissionSendMessages), serverWithMembers(), "@everyone "+roleMark(roleMods))

	require.Equal(t, http.StatusOK, res.resp.StatusCode)
	assert.False(t, res.store.msg.Mentions.Everyone, "without MENTION_EVERYONE an edit cannot add it either (CA4)")
	assert.Empty(t, res.store.msg.Mentions.RoleIDs)
}

func TestEditMessage_TooManyMentions_Is400AndNothingIsWritten(t *testing.T) {
	res := editWith(t, authorWith(canMention), serverWithMembers(), manyUsers(21))

	assert.Equal(t, http.StatusBadRequest, res.resp.StatusCode)
	assert.Equal(t, "application/problem+json", res.resp.Header.Get("Content-Type"))
	assert.Zero(t, res.store.calls, "a rejected edit does not touch the message")
	assert.Empty(t, res.pub.events)
}

func TestEditMessage_ResolverFails_Is500AndNothingIsWritten(t *testing.T) {
	resolver := serverWithMembers()
	resolver.err = errors.New("mongo down")

	res := editWith(t, authorWith(canMention), resolver, mark(userB))

	assert.Equal(t, http.StatusInternalServerError, res.resp.StatusCode)
	assert.Zero(t, res.store.calls)
}

// --- Historial ---

func TestMessages_ReturnsMentionsAndEmptyListsForMessagesWithout(t *testing.T) {
	withMentions := testMessage("hola " + mark(userB))
	withMentions.ID = "11111111-0000-4000-8000-000000000002"
	withMentions.Mentions = domain.Mentions{UserIDs: []string{userB}, RoleIDs: []string{roleMods}, Everyone: true}
	old := testMessage("de antes de SCRUM-47") // Mentions sin inicializar: como uno viejo
	srv := historyServer(memberOfTestChannel(), &memHistoryStore{history: []domain.Message{withMentions, old}})
	defer srv.Close()

	resp := getMessages(t, srv.URL+"/channels/"+testChannelID+"/messages", testUserID)
	defer resp.Body.Close()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	var body struct {
		Data []struct {
			Mentions *realtime.Mentions `json:"mentions"`
		} `json:"data"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Len(t, body.Data, 2)
	require.NotNil(t, body.Data[0].Mentions)
	assert.Equal(t, realtime.Mentions{UserIDs: []string{userB}, RoleIDs: []string{roleMods}, Everyone: true}, *body.Data[0].Mentions)
	require.NotNil(t, body.Data[1].Mentions, "mentions is required in Message")
	assert.Equal(t, realtime.Mentions{UserIDs: []string{}, RoleIDs: []string{}}, *body.Data[1].Mentions,
		"a message from before SCRUM-47 has [] and false, not null")
}
