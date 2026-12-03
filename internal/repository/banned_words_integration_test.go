package repository_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
)

func bannedWordStoreForTest(t *testing.T) (*repository.BannedWordStore, *mongo.Database) {
	t.Helper()

	client, cfg := connectForTest(t)
	db := client.Database(fmt.Sprintf("%s_test_%d", cfg.MongoDB, time.Now().UnixNano()))
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
	})

	return repository.NewBannedWordStore(db), db
}

func TestBannedWordStore_ApplyBannedWord_CreatedThenDeleted(t *testing.T) {
	store, db := bannedWordStoreForTest(t)
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC)

	applied, err := store.ApplyBannedWord(ctx, "server-1", "word-1", "spam", true, createdAt)
	require.NoError(t, err)
	assert.True(t, applied)

	contains, err := store.ContainsBannedWord(ctx, "server-1", "no spam!")
	require.NoError(t, err)
	assert.True(t, contains)

	applied, err = store.ApplyBannedWord(ctx, "server-1", "word-1", "spam", false, createdAt.Add(time.Second))
	require.NoError(t, err)
	assert.True(t, applied)

	contains, err = store.ContainsBannedWord(ctx, "server-1", "no spam!")
	require.NoError(t, err)
	assert.False(t, contains)

	assertBannedWordDocument(t, db, "server-1", "word-1", "spam", false, createdAt.Add(time.Second))
}

func TestBannedWordStore_ApplyBannedWord_DeletedBeforeCreatedKeepsTombstone(t *testing.T) {
	store, db := bannedWordStoreForTest(t)
	ctx := context.Background()
	deletedAt := time.Date(2026, 11, 9, 12, 0, 1, 0, time.UTC)

	applied, err := store.ApplyBannedWord(ctx, "server-1", "word-1", "spam", false, deletedAt)
	require.NoError(t, err)
	assert.True(t, applied)

	applied, err = store.ApplyBannedWord(ctx, "server-1", "word-1", "spam", true, deletedAt.Add(-time.Second))
	require.NoError(t, err)
	assert.False(t, applied, "a stale create must be a no-op after the newer deletion upsert")

	contains, err := store.ContainsBannedWord(ctx, "server-1", "no spam!")
	require.NoError(t, err)
	assert.False(t, contains)

	assertBannedWordDocument(t, db, "server-1", "word-1", "spam", false, deletedAt)
}

func TestBannedWordStore_ApplyBannedWord_SameEventTwiceIsIdempotent(t *testing.T) {
	store, db := bannedWordStoreForTest(t)
	ctx := context.Background()
	occurredAt := time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC)

	applied, err := store.ApplyBannedWord(ctx, "server-1", "word-1", "spam", true, occurredAt)
	require.NoError(t, err)
	assert.True(t, applied)

	applied, err = store.ApplyBannedWord(ctx, "server-1", "word-1", "spam", true, occurredAt)
	require.NoError(t, err)
	assert.False(t, applied, "replaying the same event must not apply a second write")

	count, err := db.Collection(repository.BannedWordsCollection).CountDocuments(ctx, bson.M{})
	require.NoError(t, err)
	assert.Equal(t, int64(1), count)
	assertBannedWordDocument(t, db, "server-1", "word-1", "spam", true, occurredAt)
}

func TestBannedWordStore_ApplyBannedWord_EqualOccurredAtKeepsFirstEvent(t *testing.T) {
	store, db := bannedWordStoreForTest(t)
	ctx := context.Background()
	occurredAt := time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC)

	applied, err := store.ApplyBannedWord(ctx, "server-1", "word-1", "spam", true, occurredAt)
	require.NoError(t, err)
	assert.True(t, applied)

	applied, err = store.ApplyBannedWord(ctx, "server-1", "word-1", "spam", false, occurredAt)
	require.NoError(t, err)
	assert.False(t, applied, "an event with the same timestamp must not replace the first event")

	contains, err := store.ContainsBannedWord(ctx, "server-1", "no spam!")
	require.NoError(t, err)
	assert.True(t, contains)

	assertBannedWordDocument(t, db, "server-1", "word-1", "spam", true, occurredAt)
}

func TestBannedWordStore_ApplyBannedWord_NormalizesAccentsWhenStoringAndMatching(t *testing.T) {
	store, db := bannedWordStoreForTest(t)
	ctx := context.Background()
	occurredAt := time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC)

	applied, err := store.ApplyBannedWord(ctx, "server-1", "word-1", "  Canción  ", true, occurredAt)
	require.NoError(t, err)
	require.True(t, applied)

	assertBannedWordDocument(t, db, "server-1", "word-1", "cancion", true, occurredAt)

	for _, content := range []string{"canción!", "cancion!", "cancio\u0301n!"} {
		contains, err := store.ContainsBannedWord(ctx, "server-1", content)
		require.NoError(t, err)
		assert.True(t, contains, "content %q should match the stored normalized word", content)
	}
}

func TestBannedWordStore_ForgetServerBannedWords_DeletesOnlyThatServer(t *testing.T) {
	store, db := bannedWordStoreForTest(t)
	ctx := context.Background()
	occurredAt := time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC)

	for _, entry := range []struct {
		serverID string
		wordID   string
		word     string
	}{
		{"server-1", "word-1", "spam"},
		{"server-1", "word-2", "scam"},
		{"server-2", "word-1", "spam"},
	} {
		_, err := store.ApplyBannedWord(ctx, entry.serverID, entry.wordID, entry.word, true, occurredAt)
		require.NoError(t, err)
	}

	require.NoError(t, store.ForgetServerBannedWords(ctx, "server-1"))

	count, err := db.Collection(repository.BannedWordsCollection).CountDocuments(ctx, bson.M{})
	require.NoError(t, err)
	assert.Equal(t, int64(1), count)
	contains, err := store.ContainsBannedWord(ctx, "server-1", "spam scam")
	require.NoError(t, err)
	assert.False(t, contains)
	contains, err = store.ContainsBannedWord(ctx, "server-2", "spam")
	require.NoError(t, err)
	assert.True(t, contains)
}

func assertBannedWordDocument(t *testing.T, db *mongo.Database, serverID, wordID, word string, prohibited bool, eventAt time.Time) {
	t.Helper()

	var doc struct {
		ServerID   string    `bson:"serverId"`
		Word       string    `bson:"word"`
		Prohibited bool      `bson:"prohibited"`
		EventAt    time.Time `bson:"eventAt"`
	}
	id := serverID + "\x00" + wordID
	err := db.Collection(repository.BannedWordsCollection).
		FindOne(context.Background(), bson.M{"_id": id}).Decode(&doc)
	require.NoError(t, err)
	assert.Equal(t, serverID, doc.ServerID)
	assert.Equal(t, word, doc.Word)
	assert.Equal(t, prohibited, doc.Prohibited)
	assert.True(t, doc.EventAt.Equal(eventAt))
}
