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

const deleter = "dddddddd-0000-4000-8000-000000000001"

var deleteBase = time.Date(2026, 11, 10, 10, 0, 0, 0, time.UTC)

// seedChannel crea n mensajes en un canal nuevo, uno por minuto.
func seedChannel(t *testing.T, store *repository.MessageStore, n int) (string, []domain.Message) {
	t.Helper()
	channel := uuid.NewString()
	msgs := make([]domain.Message, n)
	for i := range msgs {
		m := newTestMessageAt(channel, uuid.NewString(), "m"+string(rune('0'+i)), deleteBase.Add(time.Duration(i)*time.Minute))
		_, _, err := store.Create(context.Background(), m)
		require.NoError(t, err)
		msgs[i] = m
	}
	return channel, msgs
}

func ids(msgs []domain.Message) []string {
	out := make([]string, len(msgs))
	for i, m := range msgs {
		out[i] = m.ID
	}
	return out
}

func softDelete(t *testing.T, store *repository.MessageStore, channel, id string) {
	t.Helper()
	_, changed, err := store.SoftDelete(context.Background(), channel, id, deleter, time.Now())
	require.NoError(t, err)
	require.True(t, changed)
}

func TestMessageStore_SoftDelete_MarksItAndKeepsTheContentAsEvidence(t *testing.T) {
	store, db := messageStoreForTest(t)
	channel, msgs := seedChannel(t, store, 1)
	now := time.Date(2026, 11, 10, 15, 30, 0, 123_456_789, time.FixedZone("ART", -3*3600))

	deletedAt, changed, err := store.SoftDelete(context.Background(), channel, msgs[0].ID, deleter, now)

	require.NoError(t, err)
	assert.True(t, changed)
	assert.True(t, deletedAt.Equal(time.Date(2026, 11, 10, 18, 30, 0, 123_000_000, time.UTC)), "got deletedAt = %v: UTC and milliseconds", deletedAt)
	var raw bson.M
	require.NoError(t, db.Collection(repository.MessagesCollection).FindOne(context.Background(), bson.D{{Key: "_id", Value: msgs[0].ID}}).Decode(&raw))
	assert.Equal(t, msgs[0].Content, raw["content"], "a logical delete keeps the content for moderation")
	assert.Equal(t, deleter, raw["deletedBy"])
	assert.NotNil(t, raw["deletedAt"])
}

func TestMessageStore_SoftDelete_TwiceChangesNothing(t *testing.T) {
	store, db := messageStoreForTest(t)
	channel, msgs := seedChannel(t, store, 1)
	softDelete(t, store, channel, msgs[0].ID)

	_, changed, err := store.SoftDelete(context.Background(), channel, msgs[0].ID, "otro", time.Now().Add(time.Hour))

	require.NoError(t, err)
	assert.False(t, changed, "a retried delete must not publish again")
	var raw bson.M
	require.NoError(t, db.Collection(repository.MessagesCollection).FindOne(context.Background(), bson.D{{Key: "_id", Value: msgs[0].ID}}).Decode(&raw))
	assert.Equal(t, deleter, raw["deletedBy"], "the second delete must not overwrite who deleted it")
}

func TestMessageStore_SoftDelete_UnknownOrOtherChannelIsNotFound(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel, msgs := seedChannel(t, store, 1)

	_, _, err := store.SoftDelete(context.Background(), channel, uuid.NewString(), deleter, time.Now())
	assert.ErrorIs(t, err, domain.ErrMessageNotFound)

	_, _, err = store.SoftDelete(context.Background(), uuid.NewString(), msgs[0].ID, deleter, time.Now())
	assert.ErrorIs(t, err, domain.ErrMessageNotFound, "an id only resolves inside its own channel")

	_, err = store.Find(context.Background(), channel, msgs[0].ID)
	require.NoError(t, err)
}

func TestMessageStore_History_LeavesOutDeletedMessages(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel, msgs := seedChannel(t, store, 3)
	softDelete(t, store, channel, msgs[1].ID)

	history, hasMore, err := store.GetHistory(context.Background(), channel, nil, 10)

	require.NoError(t, err)
	assert.False(t, hasMore)
	assert.Equal(t, []string{msgs[0].ID, msgs[2].ID}, ids(history))
}

func TestMessageStore_History_PageSizeCountsOnlyVisibleMessages(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel, msgs := seedChannel(t, store, 4)
	softDelete(t, store, channel, msgs[3].ID)

	history, hasMore, err := store.GetHistory(context.Background(), channel, nil, 2)

	require.NoError(t, err)
	assert.Equal(t, []string{msgs[1].ID, msgs[2].ID}, ids(history), "a deleted message must not eat a slot of the page")
	assert.True(t, hasMore)
}

func TestMessageStore_After_LeavesOutDeletedMessages(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel, msgs := seedChannel(t, store, 3)
	softDelete(t, store, channel, msgs[1].ID)

	after, _, err := store.GetAfter(context.Background(), channel, msgs[0].ID)

	require.NoError(t, err)
	assert.Equal(t, []string{msgs[2].ID}, ids(after))
}

// Un cliente cuyo último mensaje visto se borró mientras estaba desconectado
// tiene que poder resincronizar con ese id. Si el ancla no se encontrara, el
// cliente recibiría 404 y perdería el resync.
func TestMessageStore_DeletedMessageStillWorksAsAnAfterAnchor(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel, msgs := seedChannel(t, store, 3)
	softDelete(t, store, channel, msgs[1].ID)

	after, _, err := store.GetAfter(context.Background(), channel, msgs[1].ID)

	require.NoError(t, err)
	assert.Equal(t, []string{msgs[2].ID}, ids(after))
}

func TestMessageStore_DeletedMessageStillWorksAsABeforeAnchor(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel, msgs := seedChannel(t, store, 3)
	softDelete(t, store, channel, msgs[1].ID)

	before, _, err := store.GetHistory(context.Background(), channel, &msgs[1].ID, 10)

	require.NoError(t, err)
	assert.Equal(t, []string{msgs[0].ID}, ids(before))
}

// PUT /channels/{id}/read usa Find: se puede marcar como leído un mensaje que se
// borró mientras tanto.
func TestMessageStore_Find_StillFindsADeletedMessage(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel, msgs := seedChannel(t, store, 1)
	softDelete(t, store, channel, msgs[0].ID)

	got, err := store.Find(context.Background(), channel, msgs[0].ID)

	require.NoError(t, err)
	assert.Equal(t, msgs[0].ID, got.ID)
	assert.Equal(t, msgs[0].Content, got.Content, "the content stays as evidence")
	assert.NotNil(t, got.DeletedAt, "Find says the message is deleted")
}

func TestMessageStore_LastMessages_SkipsADeletedLastMessage(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel, msgs := seedChannel(t, store, 3)
	untouched, others := seedChannel(t, store, 2)
	softDelete(t, store, channel, msgs[2].ID)

	last, err := store.LastMessages(context.Background(), []string{channel, untouched})

	require.NoError(t, err)
	assert.Equal(t, msgs[1].ID, last[channel].ID, "a deleted last message must not keep the channel unread")
	assert.Equal(t, others[1].ID, last[untouched].ID)
}

func TestMessageStore_LastMessages_ChannelWithEverythingDeletedIsAbsent(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel, msgs := seedChannel(t, store, 2)
	softDelete(t, store, channel, msgs[0].ID)
	softDelete(t, store, channel, msgs[1].ID)

	last, err := store.LastMessages(context.Background(), []string{channel})

	require.NoError(t, err)
	assert.NotContains(t, last, channel, "a channel with no visible messages is like an empty one")
}

func TestMessageStore_Edit_DeletedMessageIsNotFoundAfterSoftDelete(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel, msgs := seedChannel(t, store, 1)
	softDelete(t, store, channel, msgs[0].ID)

	_, _, err := store.Edit(context.Background(), channel, msgs[0].ID, msgs[0].AuthorID, "resucitado", domain.NoMentions(), time.Now())

	assert.ErrorIs(t, err, domain.ErrMessageNotFound)
}
