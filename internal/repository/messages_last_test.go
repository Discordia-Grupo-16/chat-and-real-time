package repository_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

func TestMessageStore_Find_ReturnsTheMessageOfThatChannel(t *testing.T) {
	store, _ := messageStoreForTest(t)
	msg := newTestMessage(uuid.NewString(), uuid.NewString(), "hola")
	_, _, err := store.Create(context.Background(), msg)
	require.NoError(t, err)

	got, err := store.Find(context.Background(), msg.ChannelID, msg.ID)

	require.NoError(t, err)
	assert.Equal(t, msg, got)
}

// El id de un mensaje de otro canal no se resuelve: si se resolviera, alguien
// podría marcar como leído un canal usando un mensaje que no es suyo.
func TestMessageStore_Find_MessageOfAnotherChannelIsNotFound(t *testing.T) {
	store, _ := messageStoreForTest(t)
	msg := newTestMessage(uuid.NewString(), uuid.NewString(), "hola")
	_, _, err := store.Create(context.Background(), msg)
	require.NoError(t, err)

	_, err = store.Find(context.Background(), uuid.NewString(), msg.ID)

	assert.ErrorIs(t, err, domain.ErrMessageNotFound)
}

func TestMessageStore_LastMessages_ReturnsTheNewestOfEachChannel(t *testing.T) {
	store, _ := messageStoreForTest(t)
	chA, chB, empty := uuid.NewString(), uuid.NewString(), uuid.NewString()
	base := time.Now().Add(-time.Hour)
	create := func(channel, content string, at time.Time) domain.Message {
		m := newTestMessageAt(channel, uuid.NewString(), content, at)
		_, _, err := store.Create(context.Background(), m)
		require.NoError(t, err)
		return m
	}
	create(chA, "a-viejo", base)
	newestA := create(chA, "a-nuevo", base.Add(2*time.Minute))
	create(chA, "a-medio", base.Add(time.Minute))
	newestB := create(chB, "b-unico", base)

	got, err := store.LastMessages(context.Background(), []string{chA, chB, empty})

	require.NoError(t, err)
	assert.Equal(t, map[string]domain.Message{chA: newestA, chB: newestB}, got,
		"got = a channel with no messages in the result, want it absent")
}

func TestMessageStore_LastMessages_SameInstantTakesTheHigherID(t *testing.T) {
	store, _ := messageStoreForTest(t)
	channel := uuid.NewString()
	at := time.Now().Add(-time.Hour)
	low := newTestMessageAt(channel, uuid.NewString(), "low", at)
	low.ID = "00000000-0000-4000-8000-000000000001"
	high := newTestMessageAt(channel, uuid.NewString(), "high", at)
	high.ID = "00000000-0000-4000-8000-000000000002"
	for _, m := range []domain.Message{high, low} {
		_, _, err := store.Create(context.Background(), m)
		require.NoError(t, err)
	}

	got, err := store.LastMessages(context.Background(), []string{channel})

	require.NoError(t, err)
	assert.Equal(t, high.ID, got[channel].ID,
		"got = %s, want the same tie-break as the history, or a channel would flip between read and unread", got[channel].ID)
}

func TestMessageStore_LastMessages_NoChannelsDoesNotQuery(t *testing.T) {
	store, _ := messageStoreForTest(t)

	got, err := store.LastMessages(context.Background(), nil)

	require.NoError(t, err)
	assert.Empty(t, got)
}
