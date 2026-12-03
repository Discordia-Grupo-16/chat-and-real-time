package transport_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// countCall es con qué se llamó a CountMentions.
type countCall struct {
	channelID string
	userID    string
	roleIDs   []string
	after     *domain.ReadState
	since     *time.Time
	limit     int64
}

func (p *memReadProjection) MentionContext(context.Context, string) (map[string]domain.MentionContext, error) {
	p.contextCalls++
	if p.contextErr != nil {
		return nil, p.contextErr
	}
	return p.contexts, nil
}

// CountMentions tiene la misma semántica que repository.MessageStore.CountMentions
// (que se prueba contra Mongo): mensajes de otros, no borrados, que mencionan
// al usuario directamente, por un rol que tiene o con @everyone, posteriores a
// lo leído y a since, hasta limit.
func (m *memReadMessages) CountMentions(
	_ context.Context, channelID, userID string, roleIDs []string,
	after *domain.ReadState, since *time.Time, limit int64,
) (int, error) {
	m.countCalls = append(m.countCalls, countCall{channelID, userID, roleIDs, after, since, limit})
	if m.countErr != nil {
		return 0, m.countErr
	}
	has := map[string]bool{}
	for _, r := range roleIDs {
		has[r] = true
	}
	n := 0
	for _, msg := range m.msgs {
		if msg.ChannelID != channelID || msg.AuthorID == userID {
			continue
		}
		mentioned := msg.Mentions.Everyone
		for _, id := range msg.Mentions.UserIDs {
			mentioned = mentioned || id == userID
		}
		for _, id := range msg.Mentions.RoleIDs {
			mentioned = mentioned || has[id]
		}
		if !mentioned {
			continue
		}
		if after != nil && !(domain.ReadState{LastReadAt: msg.CreatedAt, LastReadMessageID: msg.ID}).Advances(*after) {
			continue
		}
		if since != nil && msg.CreatedAt.Before(*since) {
			continue
		}
		n++
	}
	if int64(n) > limit {
		n = int(limit)
	}
	return n, nil
}

func mentionMessage(n int, channelID string, author string, m domain.Mentions) domain.Message {
	msg := readMsg(n, channelID, testServerID, author)
	msg.Mentions = m
	return msg
}

func mentionsUser(ids ...string) domain.Mentions {
	m := domain.NoMentions()
	m.UserIDs = ids
	return m
}

func (f *readFixture) rawUnread(t *testing.T) []map[string]any {
	t.Helper()
	resp, raw := f.do(t, http.MethodGet, "/users/me/unread", testUserID, "")
	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
	var body struct {
		Data []map[string]any `json:"data"`
	}
	require.NoError(t, json.Unmarshal(raw, &body))
	return body.Data
}

func TestUnread_MentionCount_CountsTheMessagesThatMentionTheUser(t *testing.T) { // CA1
	f := newReadFixture(t,
		mentionMessage(1, testChannelID, otherUserID, mentionsUser(testUserID)),
		mentionMessage(2, testChannelID, otherUserID, domain.NoMentions()),
		mentionMessage(3, testChannelID, otherUserID, mentionsUser(testUserID)),
		mentionMessage(4, secondChannel, otherUserID, domain.NoMentions()),
	)

	got := f.unread(t, testUserID)

	assert.Equal(t, 2, got[testChannelID].MentionCount, "two messages mention the user, the third does not")
	assert.Zero(t, got[secondChannel].MentionCount, "an unread channel without mentions counts 0")
	assert.True(t, got[secondChannel].Unread)
}

func TestUnread_MentionCount_CountsMessagesAndNotMarks(t *testing.T) {
	// El mensaje menciona al usuario directo, por su rol y con @everyone a la vez.
	m := domain.Mentions{UserIDs: []string{testUserID}, RoleIDs: []string{roleMods}, Everyone: true}
	f := newReadFixture(t, mentionMessage(1, testChannelID, otherUserID, m))
	f.projection.contexts = map[string]domain.MentionContext{testServerID: {RoleIDs: []string{roleMods}}}

	assert.Equal(t, 1, f.unread(t, testUserID)[testChannelID].MentionCount)
}

func TestUnread_MentionCount_ByRole_UsesTheRolesTheUserHasInThatServer(t *testing.T) { // CA2
	f := newReadFixture(t, mentionMessage(1, testChannelID, otherUserID, domain.Mentions{UserIDs: []string{}, RoleIDs: []string{roleMods}}))

	f.projection.contexts = map[string]domain.MentionContext{testServerID: {RoleIDs: []string{roleMods}}}
	assert.Equal(t, 1, f.unread(t, testUserID)[testChannelID].MentionCount, "the user has the role")

	f.projection.contexts = map[string]domain.MentionContext{testServerID: {RoleIDs: []string{}}}
	assert.Zero(t, f.unread(t, testUserID)[testChannelID].MentionCount,
		"the counter is computed on read: a user who lost the role stops counting it")
}

func TestUnread_MentionCount_Everyone_CountsForEveryoneButTheAuthor(t *testing.T) { // CA3
	f := newReadFixture(t,
		mentionMessage(1, testChannelID, otherUserID, domain.Mentions{UserIDs: []string{}, RoleIDs: []string{}, Everyone: true}),
		mentionMessage(2, secondChannel, testUserID, domain.Mentions{UserIDs: []string{}, RoleIDs: []string{}, Everyone: true}),
	)

	got := f.unread(t, testUserID)

	assert.Equal(t, 1, got[testChannelID].MentionCount)
	assert.Zero(t, got[secondChannel].MentionCount, "one's own @everyone does not count")
}

func TestUnread_MentionCount_OnlyCountsWhatComesAfterWhatTheUserRead(t *testing.T) {
	f := newReadFixture(t,
		mentionMessage(1, testChannelID, otherUserID, mentionsUser(testUserID)),
		mentionMessage(2, testChannelID, otherUserID, mentionsUser(testUserID)),
		mentionMessage(3, testChannelID, otherUserID, domain.NoMentions()),
	)
	path, body := putRead(testChannelID, msgID(1))
	resp, raw := f.do(t, http.MethodPut, path, testUserID, body)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))

	item := f.unread(t, testUserID)[testChannelID]

	assert.True(t, item.Unread)
	assert.Equal(t, 1, item.MentionCount, "the mention in the message read is already read")
}

func TestUnread_MentionCount_MarkingTheChannelAsReadResetsIt(t *testing.T) {
	f := newReadFixture(t, mentionMessage(1, testChannelID, otherUserID, mentionsUser(testUserID)))
	require.Equal(t, 1, f.unread(t, testUserID)[testChannelID].MentionCount)
	path, body := putRead(testChannelID, msgID(1))
	f.do(t, http.MethodPut, path, testUserID, body)

	item := f.unread(t, testUserID)[testChannelID]

	assert.False(t, item.Unread)
	assert.Zero(t, item.MentionCount)
}

func TestUnread_MentionCount_ReadChannelIsNotEvenQueried(t *testing.T) {
	f := newReadFixture(t, mentionMessage(1, testChannelID, otherUserID, mentionsUser(testUserID)))
	path, body := putRead(testChannelID, msgID(1))
	f.do(t, http.MethodPut, path, testUserID, body)

	f.unread(t, testUserID)

	assert.Empty(t, f.messages.countCalls, "a read channel has nothing after what was read: no query")
	assert.Zero(t, f.projection.contextCalls, "and if no channel is unread there is nobody to look up the roles for")
}

func TestUnread_MentionCount_AsksWithTheReadStateTheJoinDateAndTheCap(t *testing.T) {
	joined := readBase.Add(-time.Hour)
	f := newReadFixture(t,
		mentionMessage(1, testChannelID, otherUserID, domain.NoMentions()),
		mentionMessage(2, testChannelID, otherUserID, mentionsUser(testUserID)),
		mentionMessage(3, secondChannel, otherUserID, mentionsUser(testUserID)),
	)
	f.projection.contexts = map[string]domain.MentionContext{testServerID: {RoleIDs: []string{roleMods}, JoinedAt: &joined}}
	path, body := putRead(testChannelID, msgID(1))
	f.do(t, http.MethodPut, path, testUserID, body)

	f.unread(t, testUserID)

	require.Len(t, f.messages.countCalls, 2, "both channels have something unread")
	byChannel := map[string]countCall{}
	for _, c := range f.messages.countCalls {
		byChannel[c.channelID] = c
	}
	read := byChannel[testChannelID]
	require.NotNil(t, read.after)
	assert.Equal(t, msgID(1), read.after.LastReadMessageID, "from what the user read")
	assert.Equal(t, []string{roleMods}, read.roleIDs)
	assert.Equal(t, int64(100), read.limit, "the client shows 99+")
	require.NotNil(t, read.since)
	assert.True(t, read.since.Equal(joined), "and not before the user joined the server")
	assert.Nil(t, byChannel[secondChannel].after, "a channel never read counts from when the user joined")
	assert.Equal(t, testUserID, read.userID)
}

func TestUnread_MentionCount_CapsAt100(t *testing.T) {
	var msgs []domain.Message
	for i := 1; i <= 105; i++ {
		msgs = append(msgs, mentionMessage(i, testChannelID, otherUserID, mentionsUser(testUserID)))
	}
	f := newReadFixture(t, msgs...)

	assert.Equal(t, 100, f.unread(t, testUserID)[testChannelID].MentionCount)
}

func TestUnread_MentionCount_ServerWithoutContextCountsWithNoRolesAndNoFloor(t *testing.T) {
	// Una membresía proyectada antes de SCRUM-47 no tiene joinedAt ni roles.
	f := newReadFixture(t,
		mentionMessage(1, testChannelID, otherUserID, mentionsUser(testUserID)),
		mentionMessage(2, testChannelID, otherUserID, domain.Mentions{UserIDs: []string{}, RoleIDs: []string{roleMods}}),
	)
	f.projection.contexts = map[string]domain.MentionContext{}

	assert.Equal(t, 1, f.unread(t, testUserID)[testChannelID].MentionCount)
	assert.Nil(t, f.messages.countCalls[0].since)
}

func TestUnread_NotificationLevel_IsAlwaysPresentAndDefaultsToMentions(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))

	data := f.rawUnread(t)

	require.Len(t, data, 1)
	assert.Equal(t, "mentions", data[0]["notificationLevel"], "the contract requires the field, and without preferences it is the default level")
	assert.EqualValues(t, 0, data[0]["mentionCount"])
}

func TestUnread_MentionCount_ErrorIs500WithoutTheCause(t *testing.T) {
	f := newReadFixture(t, mentionMessage(1, testChannelID, otherUserID, mentionsUser(testUserID)))
	f.messages.countErr = errors.New("mongo exploded at 10.0.0.7")

	resp, raw := f.do(t, http.MethodGet, "/users/me/unread", testUserID, "")

	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	assert.Equal(t, "application/problem+json", resp.Header.Get("Content-Type"))
	assert.NotContains(t, string(raw), "10.0.0.7")
}

func TestUnread_MentionCount_ContextErrorIs500(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	f.projection.contextErr = errors.New("mongo down")

	resp, _ := f.do(t, http.MethodGet, "/users/me/unread", testUserID, "")

	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}

func TestMarkAllRead_DoesNotCountMentions(t *testing.T) {
	f := newReadFixture(t, mentionMessage(1, testChannelID, otherUserID, mentionsUser(testUserID)))

	resp, raw := f.do(t, http.MethodPut, "/users/me/read-all", testUserID, "")

	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
	assert.Empty(t, f.messages.countCalls, "marking everything as read shares the snapshot but has no use for the counts")
	assert.Zero(t, f.projection.contextCalls)
}
