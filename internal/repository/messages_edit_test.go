package repository_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
)

const (
	editChannel = "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a01"
	editAuthor  = "a3d5f8e2-9b0c-4f4e-b1a7-5d2c8e6f3b44" // el autor de newTestMessage
	editOther   = "bbbbbbbb-0000-4000-8000-000000000002"
)

func storedForEdit(t *testing.T, store *repository.MessageStore, content string) domain.Message {
	t.Helper()
	msg, created, err := store.Create(context.Background(), newTestMessage(editChannel, "c1c2c3c4-d1d2-4e3e-8f4f-a5a6b7b8c9c0", content))
	require.NoError(t, err)
	require.True(t, created)
	return msg
}

func TestMessageStore_Edit_ChangesContentAndSetsEditedAt(t *testing.T) {
	store, _ := messageStoreForTest(t)
	msg := storedForEdit(t, store, "original")
	now := time.Date(2026, 11, 9, 15, 30, 0, 123_456_789, time.FixedZone("ART", -3*3600))

	edited, changed, err := store.Edit(context.Background(), editChannel, msg.ID, editAuthor, "corregido", domain.NoMentions(), now)

	require.NoError(t, err)
	assert.True(t, changed)
	assert.Equal(t, "corregido", edited.Content)
	require.NotNil(t, edited.EditedAt)
	want := time.Date(2026, 11, 9, 18, 30, 0, 123_000_000, time.UTC)
	assert.True(t, edited.EditedAt.Equal(want), "got editedAt = %v, want %v: UTC and milliseconds, as Mongo keeps it", edited.EditedAt, want)
	assert.Equal(t, time.UTC, edited.EditedAt.Location())

	history, _, err := store.GetHistory(context.Background(), editChannel, nil, 10)
	require.NoError(t, err)
	require.Len(t, history, 1)
	assert.Equal(t, "corregido", history[0].Content)
	require.NotNil(t, history[0].EditedAt, "the history shows the message as edited")
	assert.True(t, history[0].EditedAt.Equal(*edited.EditedAt),
		"the edit response and the history must give the same date")
}

func TestMessageStore_Edit_NeverEditedMessageHasNoEditedAt(t *testing.T) {
	store, _ := messageStoreForTest(t)
	storedForEdit(t, store, "original")

	history, _, err := store.GetHistory(context.Background(), editChannel, nil, 10)

	require.NoError(t, err)
	require.Len(t, history, 1)
	assert.Nil(t, history[0].EditedAt)
}

func TestMessageStore_Edit_AnotherAuthorIsRejectedAndNothingChanges(t *testing.T) {
	store, _ := messageStoreForTest(t)
	msg := storedForEdit(t, store, "original")

	_, changed, err := store.Edit(context.Background(), editChannel, msg.ID, editOther, "pisado", domain.NoMentions(), time.Now())

	assert.ErrorIs(t, err, domain.ErrNotMessageAuthor)
	assert.False(t, changed)
	found, err := store.Find(context.Background(), editChannel, msg.ID)
	require.NoError(t, err)
	assert.Equal(t, "original", found.Content, "someone else's edit must not write")
	assert.Nil(t, found.EditedAt)
}

func TestMessageStore_Edit_MessageOfAnotherChannelIsNotFound(t *testing.T) {
	store, _ := messageStoreForTest(t)
	msg := storedForEdit(t, store, "original")

	_, _, err := store.Edit(context.Background(), "11111111-2222-4333-8444-555555555555", msg.ID, editAuthor, "x", domain.NoMentions(), time.Now())

	assert.ErrorIs(t, err, domain.ErrMessageNotFound, "an id only resolves inside the channel it was authorised against")
}

func TestMessageStore_Edit_UnknownMessageIsNotFound(t *testing.T) {
	store, _ := messageStoreForTest(t)

	_, _, err := store.Edit(context.Background(), editChannel, "11111111-0000-4000-8000-000000000999", editAuthor, "x", domain.NoMentions(), time.Now())

	assert.ErrorIs(t, err, domain.ErrMessageNotFound)
}

func TestMessageStore_Edit_DeletedMessageIsNotFoundAndNotWritten(t *testing.T) {
	store, db := messageStoreForTest(t)
	msg := storedForEdit(t, store, "original")
	_, err := db.Collection(repository.MessagesCollection).UpdateOne(context.Background(),
		bson.D{{Key: "_id", Value: msg.ID}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "deletedAt", Value: time.Now()}}}})
	require.NoError(t, err)

	_, _, err = store.Edit(context.Background(), editChannel, msg.ID, editAuthor, "resucitado", domain.NoMentions(), time.Now())

	assert.ErrorIs(t, err, domain.ErrMessageNotFound)
	var raw struct {
		Content string `bson:"content"`
	}
	require.NoError(t, db.Collection(repository.MessagesCollection).FindOne(context.Background(), bson.D{{Key: "_id", Value: msg.ID}}).Decode(&raw))
	assert.Equal(t, "original", raw.Content, "an edit must not touch a deleted message")
}

func TestMessageStore_Edit_SameContentDoesNotTouchEditedAt(t *testing.T) {
	store, _ := messageStoreForTest(t)
	msg := storedForEdit(t, store, "original")
	first, _, err := store.Edit(context.Background(), editChannel, msg.ID, editAuthor, "corregido", domain.NoMentions(), time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC))
	require.NoError(t, err)

	again, changed, err := store.Edit(context.Background(), editChannel, msg.ID, editAuthor, "corregido", domain.NoMentions(), time.Date(2026, 11, 9, 13, 0, 0, 0, time.UTC))

	require.NoError(t, err)
	assert.False(t, changed, "nothing was written, so nothing is published")
	require.NotNil(t, again.EditedAt)
	assert.True(t, again.EditedAt.Equal(*first.EditedAt), "got editedAt = %v, want the first edit %v", again.EditedAt, first.EditedAt)
}

func TestMessageStore_Edit_SameContentOnNeverEditedMessageStaysUnedited(t *testing.T) {
	store, _ := messageStoreForTest(t)
	msg := storedForEdit(t, store, "original")

	got, changed, err := store.Edit(context.Background(), editChannel, msg.ID, editAuthor, "original", domain.NoMentions(), time.Now())

	require.NoError(t, err)
	assert.False(t, changed)
	assert.Nil(t, got.EditedAt)
}

func TestMessageStore_Edit_DoesNotChangeTheOrderOfTheHistory(t *testing.T) {
	store, _ := messageStoreForTest(t)
	base := time.Date(2026, 11, 9, 10, 0, 0, 0, time.UTC)
	first, _, err := store.Create(context.Background(), newTestMessageAt(editChannel, "c1c2c3c4-d1d2-4e3e-8f4f-a5a6b7b8c9c1", "uno", base))
	require.NoError(t, err)
	_, _, err = store.Create(context.Background(), newTestMessageAt(editChannel, "c1c2c3c4-d1d2-4e3e-8f4f-a5a6b7b8c9c2", "dos", base.Add(time.Minute)))
	require.NoError(t, err)

	_, _, err = store.Edit(context.Background(), editChannel, first.ID, editAuthor, "uno corregido", domain.NoMentions(), base.Add(time.Hour))
	require.NoError(t, err)

	history, _, err := store.GetHistory(context.Background(), editChannel, nil, 10)
	require.NoError(t, err)
	require.Len(t, history, 2)
	assert.Equal(t, []string{"uno corregido", "dos"}, []string{history[0].Content, history[1].Content},
		"an edit keeps the message where it was written")
}
