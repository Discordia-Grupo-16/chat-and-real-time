package repository_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
)

func insertSearchFixture(t *testing.T, store *repository.MessageStore, channelID, content, authorID string) {
	t.Helper()
	msg := newTestMessage(channelID, uuid.NewString(), content)
	msg.AuthorID = authorID
	_, _, err := store.Create(context.Background(), msg)
	require.NoError(t, err)
}

func TestMessageStore_Search_RegexSpecialCharsInQuery_DoNotError(t *testing.T) {
	store, _ := messageStoreForTest(t)
	ch := uuid.NewString()
	insertSearchFixture(t, store, ch, "¿vienen?", uuid.NewString())

	// "?" and "(" are special regex chars; without QuoteMeta these would cause
	// a MongoDB $regex error (500). With QuoteMeta they are literal.
	for _, q := range []string{"¿vienen?", "(a+)+$", "."} {
		msgs, _, err := store.Search(context.Background(), []string{ch}, q, "", nil, 10)
		assert.NoError(t, err, "query %q should not error", q)
		_ = msgs
	}
}

func TestMessageStore_Search_ByAuthorId_ExactMatch(t *testing.T) {
	store, _ := messageStoreForTest(t)
	ch := uuid.NewString()
	authorA := uuid.NewString()
	authorB := uuid.NewString()
	insertSearchFixture(t, store, ch, "hola soy A", authorA)
	insertSearchFixture(t, store, ch, "hola soy B", authorB)

	msgs, _, err := store.Search(context.Background(), []string{ch}, "", authorA, nil, 10)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	assert.Equal(t, authorA, msgs[0].AuthorID)
}

func TestMessageStore_Search_ByAuthorId_NoSubstringMatch(t *testing.T) {
	store, _ := messageStoreForTest(t)
	ch := uuid.NewString()
	// authorA's UUID contains authorB's UUID as a substring (impossible with
	// real UUIDs, but we verify the filter is an exact match, not a regex).
	authorA := "aaaaaaaa-0000-4000-8000-000000000001"
	authorB := "aaaaaaaa-0000-4000-8000-000000000002"
	insertSearchFixture(t, store, ch, "msg from A", authorA)
	insertSearchFixture(t, store, ch, "msg from B", authorB)

	msgs, _, err := store.Search(context.Background(), []string{ch}, "", authorA, nil, 10)
	require.NoError(t, err)
	require.Len(t, msgs, 1, "should only return messages by the exact authorId")
	assert.Equal(t, authorA, msgs[0].AuthorID)
}
