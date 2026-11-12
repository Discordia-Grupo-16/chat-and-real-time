//go:build integration

package repository_test

import (
	"context"
	"fmt"
	"sync"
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

// voiceSessionsForTest arma un VoiceSessionStore sobre una base propia del
// test y la borra al terminar.
func voiceSessionsForTest(t *testing.T) (*repository.VoiceSessionStore, *mongo.Database) {
	t.Helper()

	client, cfg := connectForTest(t)
	db := client.Database(fmt.Sprintf("%s_test_%s", cfg.MongoDB, uuid.NewString()[:8]))
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
	})
	return repository.NewVoiceSessionStore(db), db
}

func voiceSession(userID, channelID string, joinedAt time.Time) domain.VoiceSession {
	return domain.VoiceSession{UserID: userID, ChannelID: channelID, ServerID: uuid.NewString(), JoinedAt: joinedAt}
}

func TestVoiceSessionStore_Swap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		previous *domain.VoiceSession
	}{
		{name: "sin sesión anterior"},
		{name: "con sesión anterior", previous: new(voiceSession("", uuid.NewString(), t1))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			store, _ := voiceSessionsForTest(t)
			ctx := context.Background()
			userID := uuid.NewString()
			if tt.previous != nil {
				tt.previous.UserID = userID
				_, err := store.Swap(ctx, *tt.previous)
				require.NoError(t, err)
			}
			next := voiceSession(userID, uuid.NewString(), t2)

			previous, err := store.Swap(ctx, next)

			require.NoError(t, err)
			if tt.previous == nil {
				assert.Nil(t, previous)
			} else {
				require.NotNil(t, previous)
				assert.Equal(t, *tt.previous, *previous)
			}
			current, err := store.Get(ctx, userID)
			require.NoError(t, err)
			require.NotNil(t, current)
			assert.Equal(t, next, *current)
		})
	}
}

func TestVoiceSessionStore_SwapIsAtomicForTheSameUser(t *testing.T) {
	t.Parallel()
	store, _ := voiceSessionsForTest(t)
	ctx := context.Background()
	userID := uuid.NewString()
	const swaps = 20

	channels := make([]string, swaps)
	previousChannels := make([]string, swaps)
	var wg sync.WaitGroup
	for i := range swaps {
		channels[i] = uuid.NewString()
		wg.Go(func() {
			previous, err := store.Swap(ctx, voiceSession(userID, channels[i], t1))
			assert.NoError(t, err)
			if previous != nil {
				previousChannels[i] = previous.ChannelID
			}
		})
	}
	wg.Wait()

	current, err := store.Get(ctx, userID)
	require.NoError(t, err)
	require.NotNil(t, current)

	// Cada Swap reemplazó exactamente a otro: los anteriores devueltos más la
	// sesión final cubren todas las salas una sola vez, y solo un Swap no
	// encontró anterior.
	seen := map[string]int{current.ChannelID: 1}
	withoutPrevious := 0
	for _, channelID := range previousChannels {
		if channelID == "" {
			withoutPrevious++
			continue
		}
		seen[channelID]++
	}
	assert.Equal(t, 1, withoutPrevious)
	assert.Len(t, seen, swaps)
	for _, channelID := range channels {
		assert.Equal(t, 1, seen[channelID], channelID)
	}
}

func TestVoiceSessionStore_GetWithoutSession(t *testing.T) {
	t.Parallel()
	store, _ := voiceSessionsForTest(t)

	session, err := store.Get(context.Background(), uuid.NewString())

	require.NoError(t, err)
	assert.Nil(t, session)
}

func TestVoiceSessionStore_DeleteIfUnchanged(t *testing.T) {
	t.Parallel()

	signedAt := time.Date(2026, 10, 12, 12, 0, 0, 123456789, time.UTC)
	tests := []struct {
		name          string
		change        func(domain.VoiceSession) domain.VoiceSession
		expectDeleted bool
	}{
		{
			name:          "misma sesión con la fecha sin truncar",
			change:        func(s domain.VoiceSession) domain.VoiceSession { return s },
			expectDeleted: true,
		},
		{
			name: "otra sala",
			change: func(s domain.VoiceSession) domain.VoiceSession {
				s.ChannelID = uuid.NewString()
				return s
			},
		},
		{
			name: "otra fecha de unión",
			change: func(s domain.VoiceSession) domain.VoiceSession {
				s.JoinedAt = s.JoinedAt.Add(time.Second)
				return s
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			store, _ := voiceSessionsForTest(t)
			ctx := context.Background()
			session := voiceSession(uuid.NewString(), uuid.NewString(), signedAt)
			_, err := store.Swap(ctx, session)
			require.NoError(t, err)

			require.NoError(t, store.DeleteIfUnchanged(ctx, tt.change(session)))

			current, err := store.Get(ctx, session.UserID)
			require.NoError(t, err)
			if tt.expectDeleted {
				assert.Nil(t, current)
			} else {
				assert.NotNil(t, current)
			}
		})
	}
}

func TestVoiceSessionStore_DeleteByChannel(t *testing.T) {
	t.Parallel()
	store, _ := voiceSessionsForTest(t)
	ctx := context.Background()
	channelID := uuid.NewString()
	inChannel := []domain.VoiceSession{
		voiceSession(uuid.NewString(), channelID, t1),
		voiceSession(uuid.NewString(), channelID, t1),
	}
	elsewhere := voiceSession(uuid.NewString(), uuid.NewString(), t1)
	for _, s := range append(inChannel, elsewhere) {
		_, err := store.Swap(ctx, s)
		require.NoError(t, err)
	}

	require.NoError(t, store.DeleteByChannel(ctx, channelID))

	for _, s := range inChannel {
		current, err := store.Get(ctx, s.UserID)
		require.NoError(t, err)
		assert.Nil(t, current)
	}
	current, err := store.Get(ctx, elsewhere.UserID)
	require.NoError(t, err)
	assert.NotNil(t, current)
}

func TestVoiceSessionStore_ByServer(t *testing.T) {
	t.Parallel()
	store, _ := voiceSessionsForTest(t)
	ctx := context.Background()
	serverID := uuid.NewString()
	inServer := []domain.VoiceSession{
		{UserID: uuid.NewString(), ChannelID: uuid.NewString(), ServerID: serverID, JoinedAt: t1},
		{UserID: uuid.NewString(), ChannelID: uuid.NewString(), ServerID: serverID, JoinedAt: t2},
	}
	other := voiceSession(uuid.NewString(), uuid.NewString(), t1)
	for _, session := range append(inServer, other) {
		_, err := store.Swap(ctx, session)
		require.NoError(t, err)
	}

	got, err := store.ByServer(ctx, serverID)

	require.NoError(t, err)
	assert.ElementsMatch(t, inServer, got)
}

func TestVoiceSessionsIndexes_CoverChannelID(t *testing.T) {
	t.Parallel()
	_, db := voiceSessionsForTest(t)
	ctx := context.Background()
	specs := repository.IndexSpecs{repository.VoiceSessionsCollection: repository.VoiceSessionsIndexes()}

	require.NoError(t, repository.EnsureIndexes(ctx, db, specs))

	cursor, err := db.Collection(repository.VoiceSessionsCollection).Indexes().List(ctx)
	require.NoError(t, err)
	var indexes []struct {
		Key bson.D `bson:"key"`
	}
	require.NoError(t, cursor.All(ctx, &indexes))
	keys := make([]bson.D, 0, len(indexes))
	for _, index := range indexes {
		keys = append(keys, index.Key)
	}
	assert.Contains(t, keys, bson.D{{Key: "channelId", Value: int32(1)}})
	assert.Contains(t, keys, bson.D{{Key: "serverId", Value: int32(1)}})
}
