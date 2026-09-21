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
