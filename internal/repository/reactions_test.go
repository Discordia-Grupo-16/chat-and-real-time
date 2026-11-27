package repository_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
)

const (
	reactorA = "aaaaaaaa-0000-4000-8000-000000000049"
	reactorB = "bbbbbbbb-0000-4000-8000-000000000049"
	thumbsUp = "👍"
	heart    = "❤️"
)

// reactionMessage crea un mensaje en un canal nuevo para reaccionarle.
func reactionMessage(t *testing.T) (*repository.MessageStore, string, string) {
	t.Helper()
	store, _ := messageStoreForTest(t)
	channel, msgs := seedChannel(t, store, 1)
	return store, channel, msgs[0].ID
}

func addReaction(t *testing.T, store *repository.MessageStore, channel, id, emoji, user string) domain.Message {
	t.Helper()
	msg, changed, err := store.AddReaction(context.Background(), channel, id, emoji, user)
	require.NoError(t, err)
	require.True(t, changed)
	return msg
}

func TestMessageStore_AddReaction_FirstReactionStartsTheList(t *testing.T) {
	store, channel, id := reactionMessage(t)

	msg, changed, err := store.AddReaction(context.Background(), channel, id, thumbsUp, reactorA)

	require.NoError(t, err)
	assert.True(t, changed)
	assert.Equal(t, []domain.Reaction{{Emoji: thumbsUp, UserIDs: []string{reactorA}}}, msg.Reactions)
	assert.Equal(t, int64(1), msg.ReactionsVersion)
}

func TestMessageStore_AddReaction_TwiceChangesNothing(t *testing.T) {
	store, channel, id := reactionMessage(t)
	addReaction(t, store, channel, id, thumbsUp, reactorA)

	msg, changed, err := store.AddReaction(context.Background(), channel, id, thumbsUp, reactorA)

	require.NoError(t, err)
	assert.False(t, changed, "a double click or a retry must not publish again")
	assert.Equal(t, []domain.Reaction{{Emoji: thumbsUp, UserIDs: []string{reactorA}}}, msg.Reactions, "the user is not added twice")
	assert.Equal(t, int64(1), msg.ReactionsVersion, "the version only moves when the reactions change")
}

func TestMessageStore_AddReaction_KeepsTheOrderOfEmojisAndUsers(t *testing.T) {
	store, channel, id := reactionMessage(t)
	addReaction(t, store, channel, id, thumbsUp, reactorA)
	addReaction(t, store, channel, id, heart, reactorA)

	msg := addReaction(t, store, channel, id, thumbsUp, reactorB)

	assert.Equal(t, []domain.Reaction{
		{Emoji: thumbsUp, UserIDs: []string{reactorA, reactorB}},
		{Emoji: heart, UserIDs: []string{reactorA}},
	}, msg.Reactions, "emojis keep the order they were first added in, users the order they reacted in")
	assert.Equal(t, int64(3), msg.ReactionsVersion)
}

func TestMessageStore_RemoveReaction_TakesOnlyThatUserOut(t *testing.T) {
	store, channel, id := reactionMessage(t)
	addReaction(t, store, channel, id, thumbsUp, reactorA)
	addReaction(t, store, channel, id, thumbsUp, reactorB)

	msg, changed, err := store.RemoveReaction(context.Background(), channel, id, thumbsUp, reactorA)

	require.NoError(t, err)
	assert.True(t, changed)
	assert.Equal(t, []domain.Reaction{{Emoji: thumbsUp, UserIDs: []string{reactorB}}}, msg.Reactions)
	assert.Equal(t, int64(3), msg.ReactionsVersion)
}

func TestMessageStore_RemoveReaction_TheLastOneTakesTheEmojiOut(t *testing.T) {
	store, channel, id := reactionMessage(t)
	addReaction(t, store, channel, id, thumbsUp, reactorA)
	addReaction(t, store, channel, id, heart, reactorA)

	msg, changed, err := store.RemoveReaction(context.Background(), channel, id, thumbsUp, reactorA)

	require.NoError(t, err)
	assert.True(t, changed)
	assert.Equal(t, []domain.Reaction{{Emoji: heart, UserIDs: []string{reactorA}}}, msg.Reactions,
		"an emoji with nobody left is not shown with zero reactions")
}

func TestMessageStore_RemoveReaction_EmptiedEmojiFreesItsPlace(t *testing.T) {
	store, channel, id := reactionMessage(t)
	for i := range domain.MaxReactionEmojis {
		addReaction(t, store, channel, id, distinctEmoji(i), reactorA)
	}
	_, _, err := store.RemoveReaction(context.Background(), channel, id, distinctEmoji(0), reactorA)
	require.NoError(t, err)

	_, changed, err := store.AddReaction(context.Background(), channel, id, thumbsUp, reactorB)

	require.NoError(t, err, "removing the last reaction of an emoji has to free its place under the limit")
	assert.True(t, changed)
}

func TestMessageStore_RemoveReaction_WhatWasNotThereChangesNothing(t *testing.T) {
	store, channel, id := reactionMessage(t)
	addReaction(t, store, channel, id, thumbsUp, reactorA)

	msg, changed, err := store.RemoveReaction(context.Background(), channel, id, thumbsUp, reactorB)

	require.NoError(t, err)
	assert.False(t, changed)
	assert.Equal(t, int64(1), msg.ReactionsVersion)
	assert.Equal(t, []domain.Reaction{{Emoji: thumbsUp, UserIDs: []string{reactorA}}}, msg.Reactions)
}

func TestMessageStore_AddReaction_LimitsDistinctEmojis(t *testing.T) {
	store, channel, id := reactionMessage(t)
	for i := range domain.MaxReactionEmojis {
		addReaction(t, store, channel, id, distinctEmoji(i), reactorA)
	}

	_, _, err := store.AddReaction(context.Background(), channel, id, thumbsUp, reactorA)
	assert.ErrorIs(t, err, domain.ErrTooManyReactions)

	msg, changed, err := store.AddReaction(context.Background(), channel, id, distinctEmoji(0), reactorB)
	require.NoError(t, err, "joining an emoji that is already there still works at the limit")
	assert.True(t, changed)
	assert.Len(t, msg.Reactions, domain.MaxReactionEmojis)
}

func TestMessageStore_Reactions_DeletedOrMissingMessageIsNotFound(t *testing.T) {
	store, channel, id := reactionMessage(t)
	addReaction(t, store, channel, id, thumbsUp, reactorA)
	softDelete(t, store, channel, id)
	ctx := context.Background()

	_, _, err := store.AddReaction(ctx, channel, id, heart, reactorB)
	assert.ErrorIs(t, err, domain.ErrMessageNotFound, "a deleted message takes no reactions")
	_, _, err = store.RemoveReaction(ctx, channel, id, thumbsUp, reactorA)
	assert.ErrorIs(t, err, domain.ErrMessageNotFound)
	_, _, err = store.AddReaction(ctx, channel, uuid.NewString(), thumbsUp, reactorA)
	assert.ErrorIs(t, err, domain.ErrMessageNotFound)
	_, _, err = store.AddReaction(ctx, uuid.NewString(), id, thumbsUp, reactorA)
	assert.ErrorIs(t, err, domain.ErrMessageNotFound, "a message of another channel counts as missing")
}

func TestMessageStore_AddReaction_ConcurrentUsersDoNotOverwriteEachOther(t *testing.T) {
	store, channel, id := reactionMessage(t)
	const users = 12

	var wg sync.WaitGroup
	errs := make(chan error, users)
	for i := range users {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := store.AddReaction(context.Background(), channel, id, thumbsUp, fmt.Sprintf("00000000-0000-4000-8000-%012d", i))
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	msgs, _, err := store.GetHistory(context.Background(), channel, nil, 10)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Len(t, msgs[0].Reactions, 1, "all the users land on the same emoji entry")
	assert.Len(t, msgs[0].Reactions[0].UserIDs, users, "no reaction is lost to a concurrent write")
	assert.Equal(t, int64(users), msgs[0].ReactionsVersion, "the version moves once per change")
}

func TestMessageStore_GetHistory_ReturnsTheReactions(t *testing.T) {
	store, channel, id := reactionMessage(t)
	addReaction(t, store, channel, id, thumbsUp, reactorA)

	msgs, _, err := store.GetHistory(context.Background(), channel, nil, 10)

	require.NoError(t, err)
	require.Len(t, msgs, 1)
	assert.Equal(t, []domain.Reaction{{Emoji: thumbsUp, UserIDs: []string{reactorA}}}, msgs[0].Reactions)
	assert.Equal(t, int64(1), msgs[0].ReactionsVersion)
}

// distinctEmoji devuelve el emoji número i de una serie de caras, todas
// distintas entre sí y de thumbsUp y heart.
func distinctEmoji(i int) string {
	return string(rune(0x1F600 + i))
}
