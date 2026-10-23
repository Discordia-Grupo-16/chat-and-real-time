package repository_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
)

// messageStoreForTest arma un MessageStore sobre una base propia del test,
// con los índices de producción, y la borra al terminar. Se salta si no hay
// un Mongo alcanzable (ver connectForTest).
func messageStoreForTest(t *testing.T) (*repository.MessageStore, *mongo.Database) {
	t.Helper()

	client, cfg := connectForTest(t)
	// Mongo no acepta '.' en el nombre de una base.
	db := client.Database(fmt.Sprintf("%s_test_%d", cfg.MongoDB, time.Now().UnixNano()))
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
	})

	require.NoError(t, repository.EnsureIndexes(context.Background(), db, repository.IndexSpecs{
		repository.MessagesCollection: repository.MessagesIndexes(),
	}))

	return repository.NewMessageStore(db), db
}

func newTestMessage(channelID, clientMessageID, content string) domain.Message {
	return domain.NewMessage(domain.Message{
		ChannelID:       channelID,
		ServerID:        "0b9a3f57-2a71-4c1e-8f2a-7c1d4b2e9c10",
		AuthorID:        "a3d5f8e2-9b0c-4f4e-b1a7-5d2c8e6f3b44",
		Content:         content,
		ClientMessageID: clientMessageID,
	}, time.Now())
}

func newTestMessageAt(channelID, clientMessageID, content string, at time.Time) domain.Message {
	return domain.NewMessage(domain.Message{
		ChannelID:       channelID,
		ServerID:        "0b9a3f57-2a71-4c1e-8f2a-7c1d4b2e9c10",
		AuthorID:        "a3d5f8e2-9b0c-4f4e-b1a7-5d2c8e6f3b44",
		Content:         content,
		ClientMessageID: clientMessageID,
	}, at)
}

func TestMessageStore_Create_InsertsNewMessage(t *testing.T) {
	store, db := messageStoreForTest(t)
	msg := newTestMessage(uuid.NewString(), uuid.NewString(), "hola")

	stored, created, err := store.Create(context.Background(), msg)

	require.NoError(t, err)
	assert.True(t, created)
	assert.Equal(t, msg, stored)

	var doc bson.M
	require.NoError(t, db.Collection(repository.MessagesCollection).
		FindOne(context.Background(), bson.D{{Key: "_id", Value: msg.ID}}).Decode(&doc))
	assert.Equal(t, msg.ChannelID, doc["channelId"])
	assert.Equal(t, msg.ServerID, doc["serverId"])
	assert.Equal(t, msg.AuthorID, doc["authorId"])
	assert.Equal(t, "hola", doc["content"])
	assert.Equal(t, msg.ClientMessageID, doc["clientMessageId"])
	assert.IsType(t, bson.DateTime(0), doc["createdAt"], "createdAt se guarda como date, no como string")
}

func TestMessageStore_Create_SameClientMessageIDInSameChannel_ReturnsOriginal(t *testing.T) {
	store, db := messageStoreForTest(t)
	channelID, clientMessageID := uuid.NewString(), uuid.NewString()

	original, created, err := store.Create(context.Background(), newTestMessage(channelID, clientMessageID, "hola"))
	require.NoError(t, err)
	require.True(t, created)

	// El reenvío llega con otro _id y otro createdAt (NewMessage corre de
	// nuevo en cada envío), y acá también con otro contenido.
	retry := newTestMessage(channelID, clientMessageID, "hola de nuevo")
	stored, created, err := store.Create(context.Background(), retry)

	require.NoError(t, err)
	assert.False(t, created)
	assert.Equal(t, original, stored, "el reenvío devuelve el mensaje original tal cual, createdAt incluido")

	count, err := db.Collection(repository.MessagesCollection).CountDocuments(context.Background(), bson.D{})
	require.NoError(t, err)
	assert.Equal(t, int64(1), count)
}

func TestMessageStore_Create_SameClientMessageIDInOtherChannel_IsANewMessage(t *testing.T) {
	store, _ := messageStoreForTest(t)
	clientMessageID := uuid.NewString()

	_, created, err := store.Create(context.Background(), newTestMessage(uuid.NewString(), clientMessageID, "hola"))
	require.NoError(t, err)
	require.True(t, created)

	_, created, err = store.Create(context.Background(), newTestMessage(uuid.NewString(), clientMessageID, "hola"))

	require.NoError(t, err)
	assert.True(t, created, "el índice único es por {channelId, clientMessageId}, no por clientMessageId solo")
}

func TestMessageStore_Create_FailsWhenMongoIsGone(t *testing.T) {
	client, cfg := connectForTest(t)
	store := repository.NewMessageStore(client.Database(cfg.MongoDB))
	require.NoError(t, client.Disconnect(context.Background()))

	_, created, err := store.Create(context.Background(), newTestMessage(uuid.NewString(), uuid.NewString(), "hola"))

	assert.Error(t, err)
	assert.False(t, created)
}

func TestMessageStore_GetHistory_ReturnsMessagesInAscendingOrder(t *testing.T) {
	store, _ := messageStoreForTest(t)
	ch := uuid.NewString()
	base := time.Now().UTC().Truncate(time.Millisecond)

	m1, _, _ := store.Create(context.Background(), newTestMessageAt(ch, uuid.NewString(), "one", base.Add(-2*time.Second)))
	m2, _, _ := store.Create(context.Background(), newTestMessageAt(ch, uuid.NewString(), "two", base.Add(-time.Second)))
	m3, _, _ := store.Create(context.Background(), newTestMessageAt(ch, uuid.NewString(), "three", base))

	msgs, hasMore, err := store.GetHistory(context.Background(), ch, nil, 10)

	require.NoError(t, err)
	assert.False(t, hasMore)
	require.Len(t, msgs, 3)
	assert.Equal(t, m1.ID, msgs[0].ID)
	assert.Equal(t, m2.ID, msgs[1].ID)
	assert.Equal(t, m3.ID, msgs[2].ID)
}

func TestMessageStore_GetHistory_HasMoreWhenExceedsLimit(t *testing.T) {
	store, _ := messageStoreForTest(t)
	ch := uuid.NewString()
	base := time.Now().UTC().Truncate(time.Millisecond)

	for i := range 6 {
		_, _, err := store.Create(context.Background(), newTestMessageAt(ch, uuid.NewString(), fmt.Sprintf("msg-%d", i), base.Add(time.Duration(i)*time.Second)))
		require.NoError(t, err)
	}

	msgs, hasMore, err := store.GetHistory(context.Background(), ch, nil, 5)

	require.NoError(t, err)
	assert.True(t, hasMore)
	assert.Len(t, msgs, 5)
	// Devuelve los 5 más recientes en orden ascendente.
	assert.Equal(t, "msg-1", msgs[0].Content)
	assert.Equal(t, "msg-5", msgs[4].Content)
}

func TestMessageStore_GetHistory_WithBeforeID_ReturnsPreviousPage(t *testing.T) {
	store, _ := messageStoreForTest(t)
	ch := uuid.NewString()
	base := time.Now().UTC().Truncate(time.Millisecond)

	var inserted []domain.Message
	for i := range 5 {
		m, _, err := store.Create(context.Background(), newTestMessageAt(ch, uuid.NewString(), fmt.Sprintf("msg-%d", i), base.Add(time.Duration(i)*time.Second)))
		require.NoError(t, err)
		inserted = append(inserted, m)
	}

	anchor := inserted[2].ID
	got, hasMore, err := store.GetHistory(context.Background(), ch, &anchor, 10)

	require.NoError(t, err)
	assert.False(t, hasMore)
	require.Len(t, got, 2)
	assert.Equal(t, inserted[0].ID, got[0].ID)
	assert.Equal(t, inserted[1].ID, got[1].ID)
}

func TestMessageStore_GetHistory_EmptyChannel_ReturnsEmpty(t *testing.T) {
	store, _ := messageStoreForTest(t)

	msgs, hasMore, err := store.GetHistory(context.Background(), uuid.NewString(), nil, 50)

	require.NoError(t, err)
	assert.False(t, hasMore)
	assert.Empty(t, msgs)
}

func TestMessageStore_GetHistory_UnknownBeforeID_ReturnsNotFound(t *testing.T) {
	store, _ := messageStoreForTest(t)
	ch := uuid.NewString()
	_, _, _ = store.Create(context.Background(), newTestMessage(ch, uuid.NewString(), "hola"))

	unknown := uuid.NewString()
	msgs, hasMore, err := store.GetHistory(context.Background(), ch, &unknown, 10)

	assert.ErrorIs(t, err, domain.ErrBeforeAnchorNotFound)
	assert.False(t, hasMore)
	assert.Nil(t, msgs)
}

func TestMessageStore_GetAfter_ReturnsMissedMessagesInAscendingOrder(t *testing.T) {
	store, _ := messageStoreForTest(t)
	ch := uuid.NewString()
	base := time.Now().UTC().Truncate(time.Millisecond)

	anchor, _, _ := store.Create(context.Background(), newTestMessageAt(ch, uuid.NewString(), "anchor", base.Add(-2*time.Second)))
	_, _, _ = store.Create(context.Background(), newTestMessageAt(ch, uuid.NewString(), "missed-1", base.Add(-time.Second)))
	_, _, _ = store.Create(context.Background(), newTestMessageAt(ch, uuid.NewString(), "missed-2", base))

	got, hasMore, err := store.GetAfter(context.Background(), ch, anchor.ID)

	require.NoError(t, err)
	assert.False(t, hasMore)
	require.Len(t, got, 2)
	assert.Equal(t, "missed-1", got[0].Content)
	assert.Equal(t, "missed-2", got[1].Content)
}

func TestMessageStore_GetAfter_UnknownID_ReturnsNil(t *testing.T) {
	store, _ := messageStoreForTest(t)
	ch := uuid.NewString()
	_, _, _ = store.Create(context.Background(), newTestMessage(ch, uuid.NewString(), "hola"))

	got, _, err := store.GetAfter(context.Background(), ch, uuid.NewString())

	assert.ErrorIs(t, err, domain.ErrAfterAnchorNotFound)
	assert.Nil(t, got)
}

func TestMessageStore_GetAfter_NoMessagesAfterLatest_ReturnsEmpty(t *testing.T) {
	store, _ := messageStoreForTest(t)
	ch := uuid.NewString()
	last, _, _ := store.Create(context.Background(), newTestMessage(ch, uuid.NewString(), "ultimo"))

	got, hasMore, err := store.GetAfter(context.Background(), ch, last.ID)

	require.NoError(t, err)
	assert.False(t, hasMore)
	assert.Empty(t, got)
}

func TestMessageStore_GetHistory_WithEqualCreatedAt_CursorFallsBackToID(t *testing.T) {
	store, _ := messageStoreForTest(t)
	ch := uuid.NewString()
	sameTime := time.Now().UTC().Truncate(time.Millisecond)

	for i := range 3 {
		_, _, err := store.Create(context.Background(), newTestMessageAt(ch, uuid.NewString(), fmt.Sprintf("msg-%d", i), sameTime))
		require.NoError(t, err)
	}

	// Get initial history to discover the sort order (by _id when createdAt is equal).
	all, _, err := store.GetHistory(context.Background(), ch, nil, 10)
	require.NoError(t, err)
	require.Len(t, all, 3)

	// Use the last message (largest _id in sort order) as the before anchor.
	anchor := all[2].ID
	got, _, err := store.GetHistory(context.Background(), ch, &anchor, 10)
	require.NoError(t, err)
	require.Len(t, got, 2, "cursor with equal createdAt must fall back to _id ordering")
	assert.Equal(t, all[0].ID, got[0].ID)
	assert.Equal(t, all[1].ID, got[1].ID)
}
