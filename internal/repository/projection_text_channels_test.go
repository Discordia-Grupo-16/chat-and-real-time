package repository_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

func TestProjection_TextChannels_OnlyTextChannelsNotDeletedOfThoseServers(t *testing.T) {
	store := projectionForTest(t)
	ctx := context.Background()
	server, otherServer := uuid.NewString(), uuid.NewString()
	mk := func(serverID, typ string) domain.Channel {
		return domain.Channel{ID: uuid.NewString(), ServerID: serverID, Name: "c", Type: typ}
	}
	text, voice, deleted, elsewhere := mk(server, "text"), mk(server, "voice"), mk(server, "text"), mk(otherServer, "text")
	for _, ch := range []domain.Channel{text, voice, deleted, elsewhere} {
		_, err := store.ApplyChannelCreated(ctx, ch, t1)
		require.NoError(t, err)
	}
	_, err := store.ApplyChannelDeleted(ctx, deleted.ID, t2)
	require.NoError(t, err)

	got, err := store.TextChannels(ctx, []string{server})

	require.NoError(t, err)
	assert.Equal(t, []domain.Channel{text}, got,
		"got = %v, want only the live text channel: voice has no history and a deleted channel must not show as unread", got)
}

func TestProjection_TextChannels_NoServersReturnsNothing(t *testing.T) {
	store := projectionForTest(t)

	got, err := store.TextChannels(context.Background(), nil)

	require.NoError(t, err)
	assert.Empty(t, got)
}
