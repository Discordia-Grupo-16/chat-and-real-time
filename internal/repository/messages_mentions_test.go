package repository_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
)

const (
	mentionAuthor = "a1a1a1a1-0000-4000-8000-000000000047"
	mentioned     = "b2b2b2b2-0000-4000-8000-000000000047"
	roleMod       = "c3c3c3c3-0000-4000-8000-000000000047"
	roleOther     = "d4d4d4d4-0000-4000-8000-000000000047"
)

// mentionMsg arma un mensaje de author en channel, a la hora at, con las
// menciones ya resueltas.
func mentionMsg(channel, author string, at time.Time, m domain.Mentions) domain.Message {
	return domain.NewMessage(domain.Message{
		ChannelID:       channel,
		ServerID:        "0b9a3f57-2a71-4c1e-8f2a-7c1d4b2e9c10",
		AuthorID:        author,
		Content:         "mensaje con menciones",
		ClientMessageID: uuid.NewString(),
		Mentions:        m,
	}, at)
}

func storeMsg(t *testing.T, store *repository.MessageStore, msg domain.Message) domain.Message {
	t.Helper()
	stored, created, err := store.Create(context.Background(), msg)
	require.NoError(t, err)
	require.True(t, created)
	return stored
}

func mentioning(users []string, roles []string, everyone bool) domain.Mentions {
	m := domain.NoMentions()
	m.UserIDs = append(m.UserIDs, users...)
	m.RoleIDs = append(m.RoleIDs, roles...)
	m.Everyone = everyone
	return m
}

func countMentions(t *testing.T, store *repository.MessageStore, channel string, roles []string, after *domain.ReadState, since *time.Time) int {
	t.Helper()
	n, err := store.CountMentions(context.Background(), channel, mentioned, roles, after, since, 100)
	require.NoError(t, err)
	return n
}

func TestMessageStore_Create_StoresMentionsAndTheHistoryReturnsThem(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel := uuid.NewString()
	want := mentioning([]string{mentioned}, []string{roleMod}, true)
	storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1, want))

	history, _, err := store.GetHistory(context.Background(), channel, nil, 10)

	require.NoError(t, err)
	require.Len(t, history, 1)
	assert.Equal(t, want, history[0].Mentions)
}

func TestMessageStore_Message_WithoutMentionsComesBackWithEmptyLists(t *testing.T) {
	store, db := messageStoreForTest(t)
	channel := uuid.NewString()
	storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1, domain.NoMentions()))

	var raw bson.M
	require.NoError(t, db.Collection(repository.MessagesCollection).FindOne(context.Background(), bson.D{{Key: "channelId", Value: channel}}).Decode(&raw))
	assert.NotContains(t, raw, "mentions", "a message that mentions nobody does not carry the field, like one from before SCRUM-47")

	history, _, err := store.GetHistory(context.Background(), channel, nil, 10)
	require.NoError(t, err)
	require.Len(t, history, 1)
	assert.Equal(t, domain.NoMentions(), history[0].Mentions, "the contract wants [] and false, never null")
	assert.NotNil(t, history[0].Mentions.UserIDs)
	assert.NotNil(t, history[0].Mentions.RoleIDs)
}

func TestMessageStore_Message_FromBeforeSCRUM47ComesBackWithEmptyMentions(t *testing.T) {
	store, db := messageStoreForTest(t)
	channel := uuid.NewString()
	_, err := db.Collection(repository.MessagesCollection).InsertOne(context.Background(), bson.D{
		{Key: "_id", Value: uuid.NewString()},
		{Key: "channelId", Value: channel},
		{Key: "serverId", Value: uuid.NewString()},
		{Key: "authorId", Value: mentionAuthor},
		{Key: "content", Value: "viejo"},
		{Key: "createdAt", Value: t1},
		{Key: "clientMessageId", Value: uuid.NewString()},
	})
	require.NoError(t, err)

	history, _, err := store.GetHistory(context.Background(), channel, nil, 10)

	require.NoError(t, err)
	require.Len(t, history, 1)
	assert.Equal(t, domain.NoMentions(), history[0].Mentions)
}

func TestMessageStore_Edit_ReplacesTheMentions(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel := uuid.NewString()
	msg := storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1, mentioning([]string{mentioned}, nil, false)))

	edited, changed, err := store.Edit(context.Background(), channel, msg.ID, mentionAuthor, "ahora a todos",
		mentioning(nil, []string{roleMod}, true), t2)

	require.NoError(t, err)
	require.True(t, changed)
	assert.Equal(t, mentioning(nil, []string{roleMod}, true), edited.Mentions)

	history, _, err := store.GetHistory(context.Background(), channel, nil, 10)
	require.NoError(t, err)
	assert.Equal(t, edited.Mentions, history[0].Mentions, "the edit response and the history must agree")
}

func TestMessageStore_Edit_RemovingTheMarkStopsCounting(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel := uuid.NewString()
	msg := storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1, mentioning([]string{mentioned}, nil, false)))
	require.Equal(t, 1, countMentions(t, store, channel, nil, nil, nil))

	_, changed, err := store.Edit(context.Background(), channel, msg.ID, mentionAuthor, "sin mención", domain.NoMentions(), t2)

	require.NoError(t, err)
	require.True(t, changed)
	assert.Equal(t, 0, countMentions(t, store, channel, nil, nil, nil), "the counter is computed on read, so a removed mention stops counting")
}

func TestMessageStore_Edit_WithTheSameContentDoesNotTouchTheMentions(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel := uuid.NewString()
	msg := storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1, mentioning([]string{mentioned}, nil, false)))

	got, changed, err := store.Edit(context.Background(), channel, msg.ID, mentionAuthor, msg.Content, domain.NoMentions(), t2)

	require.NoError(t, err)
	assert.False(t, changed)
	assert.Equal(t, []string{mentioned}, got.Mentions.UserIDs, "an edit that changes nothing must not recompute anything")
}

func TestMessageStore_CountMentions(t *testing.T) {
	ctx := context.Background()

	t.Run("cuenta la mención directa (CA1)", func(t *testing.T) {
		store, _ := messageStoreForTest(t)
		channel := uuid.NewString()
		storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1, mentioning([]string{mentioned}, nil, false)))
		storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1.Add(time.Second), domain.NoMentions()))

		assert.Equal(t, 1, countMentions(t, store, channel, nil, nil, nil))
	})

	t.Run("cuenta mensajes y no marcas: directa, rol y everyone en el mismo mensaje suman uno", func(t *testing.T) {
		store, _ := messageStoreForTest(t)
		channel := uuid.NewString()
		storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1, mentioning([]string{mentioned}, []string{roleMod}, true)))

		assert.Equal(t, 1, countMentions(t, store, channel, []string{roleMod}, nil, nil))
	})

	t.Run("cuenta la mención a un rol que el usuario tiene (CA2) y no la de uno que no tiene", func(t *testing.T) {
		store, _ := messageStoreForTest(t)
		channel := uuid.NewString()
		storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1, mentioning(nil, []string{roleMod}, false)))
		storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1.Add(time.Second), mentioning(nil, []string{roleOther}, false)))

		assert.Equal(t, 1, countMentions(t, store, channel, []string{roleMod}, nil, nil))
		assert.Equal(t, 0, countMentions(t, store, channel, nil, nil, nil), "without roles, a role mention does not reach the user")
	})

	t.Run("cuenta @everyone (CA3)", func(t *testing.T) {
		store, _ := messageStoreForTest(t)
		channel := uuid.NewString()
		storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1, mentioning(nil, nil, true)))

		assert.Equal(t, 1, countMentions(t, store, channel, nil, nil, nil))
	})

	t.Run("no cuenta los mensajes propios, aunque se mencione a sí mismo o use @everyone", func(t *testing.T) {
		store, _ := messageStoreForTest(t)
		channel := uuid.NewString()
		storeMsg(t, store, mentionMsg(channel, mentioned, t1, mentioning([]string{mentioned}, nil, true)))

		assert.Equal(t, 0, countMentions(t, store, channel, nil, nil, nil))
	})

	t.Run("no cuenta los mensajes borrados", func(t *testing.T) {
		store, _ := messageStoreForTest(t)
		channel := uuid.NewString()
		msg := storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1, mentioning([]string{mentioned}, nil, false)))
		_, changed, err := store.SoftDelete(ctx, channel, msg.ID, mentionAuthor, t2)
		require.NoError(t, err)
		require.True(t, changed)

		assert.Equal(t, 0, countMentions(t, store, channel, nil, nil, nil))
	})

	t.Run("no cuenta lo de otro canal", func(t *testing.T) {
		store, _ := messageStoreForTest(t)
		storeMsg(t, store, mentionMsg(uuid.NewString(), mentionAuthor, t1, mentioning([]string{mentioned}, nil, false)))

		assert.Equal(t, 0, countMentions(t, store, uuid.NewString(), nil, nil, nil))
	})

	t.Run("con estado de lectura cuenta solo lo posterior al último leído", func(t *testing.T) {
		store, _ := messageStoreForTest(t)
		channel := uuid.NewString()
		old := storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1, mentioning([]string{mentioned}, nil, false)))
		readUntil := storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1.Add(time.Second), mentioning([]string{mentioned}, nil, false)))
		storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1.Add(2*time.Second), mentioning([]string{mentioned}, nil, false)))
		storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1.Add(3*time.Second), mentioning(nil, nil, true)))
		require.NotEqual(t, old.ID, readUntil.ID)

		after := &domain.ReadState{ChannelID: channel, LastReadMessageID: readUntil.ID, LastReadAt: readUntil.CreatedAt}

		assert.Equal(t, 2, countMentions(t, store, channel, nil, after, nil), "the read message itself does not count, the two after it do")
		assert.Equal(t, 4, countMentions(t, store, channel, nil, &domain.ReadState{
			ChannelID: channel, LastReadMessageID: "00000000-0000-4000-8000-000000000000", LastReadAt: t1.Add(-time.Hour),
		}, nil), "a read state from before everything counts everything")
	})

	t.Run("con dos mensajes en el mismo milisegundo, el desempate es por id como en el historial", func(t *testing.T) {
		store, _ := messageStoreForTest(t)
		channel := uuid.NewString()
		first := mentionMsg(channel, mentionAuthor, t1, mentioning([]string{mentioned}, nil, false))
		first.ID = "00000000-0000-4000-8000-000000000001"
		second := mentionMsg(channel, mentionAuthor, t1, mentioning([]string{mentioned}, nil, false))
		second.ID = "00000000-0000-4000-8000-000000000002"
		storeMsg(t, store, first)
		storeMsg(t, store, second)

		after := &domain.ReadState{ChannelID: channel, LastReadMessageID: first.ID, LastReadAt: first.CreatedAt}

		assert.Equal(t, 1, countMentions(t, store, channel, nil, after, nil))
	})

	t.Run("con since no cuenta lo anterior a cuando entró al servidor", func(t *testing.T) {
		store, _ := messageStoreForTest(t)
		channel := uuid.NewString()
		storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1, mentioning(nil, nil, true)))
		storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1.Add(10*time.Second), mentioning(nil, nil, true)))
		joined := t1.Add(5 * time.Second)

		assert.Equal(t, 1, countMentions(t, store, channel, nil, nil, &joined), "an old @everyone must not reach someone who just joined")
		assert.Equal(t, 2, countMentions(t, store, channel, nil, nil, nil))
	})

	t.Run("corta en el límite", func(t *testing.T) {
		store, _ := messageStoreForTest(t)
		channel := uuid.NewString()
		for i := 0; i < 5; i++ {
			storeMsg(t, store, mentionMsg(channel, mentionAuthor, t1.Add(time.Duration(i)*time.Second), mentioning([]string{mentioned}, nil, false)))
		}

		got, err := store.CountMentions(ctx, channel, mentioned, nil, nil, nil, 3)

		require.NoError(t, err)
		assert.Equal(t, 3, got, "the client shows 99+, so counting past the cap is wasted work")
	})
}
