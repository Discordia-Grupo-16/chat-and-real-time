//go:build integration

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

// voiceRoomsForTest builds a VoiceRoomStore on a database of its own and drops
// it when the test ends. It is skipped when there is no reachable Mongo.
func voiceRoomsForTest(t *testing.T) (*repository.VoiceRoomStore, *mongo.Database) {
	t.Helper()

	client, cfg := connectForTest(t)
	db := client.Database(fmt.Sprintf("%s_test_%s", cfg.MongoDB, uuid.NewString()[:8]))
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
	})
	return repository.NewVoiceRoomStore(db), db
}

func voiceRoom(channelID, serverID string, syncedAt time.Time, userIDs ...string) domain.VoiceRoom {
	participants := make([]domain.VoiceParticipant, 0, len(userIDs))
	for i, userID := range userIDs {
		participants = append(participants, domain.VoiceParticipant{
			UserID:   userID,
			JoinedAt: t1.Add(time.Duration(i) * time.Second),
		})
	}
	return domain.VoiceRoom{ChannelID: channelID, ServerID: serverID, Participants: participants, SyncedAt: syncedAt}
}

func TestVoiceRoomStore_SaveAndByServer(t *testing.T) {
	t.Parallel()
	store, _ := voiceRoomsForTest(t)
	ctx := context.Background()
	serverID, channelID := uuid.NewString(), uuid.NewString()
	room := voiceRoom(channelID, serverID, t1, uuid.NewString(), uuid.NewString())

	applied, err := store.Save(ctx, room)

	require.NoError(t, err)
	assert.True(t, applied)
	rooms, err := store.ByServer(ctx, serverID)
	require.NoError(t, err)
	assert.Equal(t, []domain.VoiceRoom{room}, rooms)
}

func TestVoiceRoomStore_SaveKeepsTheNewerSnapshot(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		secondSavedAt time.Time
		expectApplied bool
		expectedUsers int
	}{
		{name: "an older snapshot does not overwrite a newer one", secondSavedAt: t1.Add(-time.Second), expectedUsers: 2},
		{name: "a repeated snapshot changes nothing", secondSavedAt: t1, expectedUsers: 2},
		{name: "a newer snapshot overwrites", secondSavedAt: t2, expectApplied: true, expectedUsers: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			store, _ := voiceRoomsForTest(t)
			ctx := context.Background()
			serverID, channelID := uuid.NewString(), uuid.NewString()
			first := voiceRoom(channelID, serverID, t1, uuid.NewString(), uuid.NewString())
			second := voiceRoom(channelID, serverID, tt.secondSavedAt, uuid.NewString())
			_, err := store.Save(ctx, first)
			require.NoError(t, err)

			applied, err := store.Save(ctx, second)

			require.NoError(t, err)
			assert.Equal(t, tt.expectApplied, applied)
			rooms, err := store.ByServer(ctx, serverID)
			require.NoError(t, err)
			require.Len(t, rooms, 1)
			assert.Len(t, rooms[0].Participants, tt.expectedUsers)
		})
	}
}

func TestVoiceRoomStore_EmptyRoomIsStoredEmptyAndKeepsItsWatermark(t *testing.T) {
	t.Parallel()
	store, db := voiceRoomsForTest(t)
	ctx := context.Background()
	serverID, channelID := uuid.NewString(), uuid.NewString()
	_, err := store.Save(ctx, voiceRoom(channelID, serverID, t1, uuid.NewString()))
	require.NoError(t, err)

	applied, err := store.Save(ctx, voiceRoom(channelID, serverID, t2))

	require.NoError(t, err)
	assert.True(t, applied)

	// The document stays, with [] and not null, so a late snapshot cannot
	// bring back people who already left (W8).
	var doc bson.M
	require.NoError(t, db.Collection(repository.VoiceRoomsCollection).
		FindOne(ctx, bson.D{{Key: "_id", Value: channelID}}).Decode(&doc))
	assert.Empty(t, doc["participants"])
	assert.NotNil(t, doc["participants"])

	applied, err = store.Save(ctx, voiceRoom(channelID, serverID, t1, uuid.NewString()))
	require.NoError(t, err)
	assert.False(t, applied, "the late snapshot must not resurrect the room")

	rooms, err := store.ByServer(ctx, serverID)
	require.NoError(t, err)
	assert.Empty(t, rooms, "ByServer only returns the rooms that have people")
}

func TestVoiceRoomStore_ByServerOnlyReturnsRoomsWithPeopleOfThatServer(t *testing.T) {
	t.Parallel()
	store, _ := voiceRoomsForTest(t)
	ctx := context.Background()
	serverID := uuid.NewString()
	withPeople := voiceRoom(uuid.NewString(), serverID, t1, uuid.NewString())
	for _, room := range []domain.VoiceRoom{
		withPeople,
		voiceRoom(uuid.NewString(), serverID, t1),
		voiceRoom(uuid.NewString(), uuid.NewString(), t1, uuid.NewString()),
	} {
		_, err := store.Save(ctx, room)
		require.NoError(t, err)
	}

	rooms, err := store.ByServer(ctx, serverID)

	require.NoError(t, err)
	assert.Equal(t, []domain.VoiceRoom{withPeople}, rooms)
}

func TestVoiceRoomStore_ByServerWithoutRoomsIsEmptyNotNil(t *testing.T) {
	t.Parallel()
	store, _ := voiceRoomsForTest(t)

	rooms, err := store.ByServer(context.Background(), uuid.NewString())

	require.NoError(t, err)
	assert.NotNil(t, rooms)
	assert.Empty(t, rooms)
}

func TestVoiceRoomStore_DeleteByChannel(t *testing.T) {
	t.Parallel()
	store, _ := voiceRoomsForTest(t)
	ctx := context.Background()
	serverID := uuid.NewString()
	deleted := voiceRoom(uuid.NewString(), serverID, t1, uuid.NewString())
	kept := voiceRoom(uuid.NewString(), serverID, t1, uuid.NewString())
	for _, room := range []domain.VoiceRoom{deleted, kept} {
		_, err := store.Save(ctx, room)
		require.NoError(t, err)
	}

	require.NoError(t, store.DeleteByChannel(ctx, deleted.ChannelID))

	rooms, err := store.ByServer(ctx, serverID)
	require.NoError(t, err)
	assert.Equal(t, []domain.VoiceRoom{kept}, rooms)
}

func TestVoiceRoomsIndexes_CoverServerID(t *testing.T) {
	t.Parallel()
	_, db := voiceRoomsForTest(t)
	ctx := context.Background()
	specs := repository.IndexSpecs{repository.VoiceRoomsCollection: repository.VoiceRoomsIndexes()}

	require.NoError(t, repository.EnsureIndexes(ctx, db, specs))

	cursor, err := db.Collection(repository.VoiceRoomsCollection).Indexes().List(ctx)
	require.NoError(t, err)
	var indexes []struct {
		Key bson.D `bson:"key"`
	}
	require.NoError(t, cursor.All(ctx, &indexes))
	keys := make([]bson.D, 0, len(indexes))
	for _, index := range indexes {
		keys = append(keys, index.Key)
	}
	assert.Contains(t, keys, bson.D{{Key: "serverId", Value: int32(1)}})
}
