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

	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
)

// presenceForTest arma un PresenceStore con sus índices sobre una base propia
// del test y la borra al terminar.
func presenceForTest(t *testing.T) (*repository.PresenceStore, *mongo.Collection) {
	t.Helper()

	client, cfg := connectForTest(t)
	db := client.Database(fmt.Sprintf("%s_test_%s", cfg.MongoDB, uuid.NewString()[:8]))
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
	})
	require.NoError(t, repository.EnsureIndexes(context.Background(), db, repository.IndexSpecs{
		repository.PresenceInstancesCollection: repository.PresenceInstancesIndexes(),
	}))
	return repository.NewPresenceStore(db), db.Collection(repository.PresenceInstancesCollection)
}

func TestPresenceStore_TouchKeepsOneDocumentPerUserAndInstance(t *testing.T) {
	store, instances := presenceForTest(t)
	ctx := context.Background()
	first := time.Now().Add(-time.Minute).UTC().Truncate(time.Millisecond)
	second := first.Add(15 * time.Second)

	require.NoError(t, store.Touch(ctx, "a", map[string]int{"u1": 1, "u2": 1}, first))
	require.NoError(t, store.Touch(ctx, "a", map[string]int{"u1": 2}, second))

	total, err := instances.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 2, total)

	var doc struct {
		Connections int       `bson:"connections"`
		LastSeen    time.Time `bson:"lastSeen"`
	}
	require.NoError(t, instances.FindOne(ctx, bson.D{{Key: "userId", Value: "u1"}}).Decode(&doc))
	assert.Equal(t, 2, doc.Connections)
	assert.True(t, second.Equal(doc.LastSeen))
}

func TestPresenceStore_TouchWithoutUsersDoesNothing(t *testing.T) {
	store, _ := presenceForTest(t)

	assert.NoError(t, store.Touch(context.Background(), "a", nil, time.Now()))
}

func TestPresenceStore_ActiveInstancesIgnoresStaleHeartbeats(t *testing.T) {
	store, _ := presenceForTest(t)
	ctx := context.Background()
	now := time.Now()
	require.NoError(t, store.Touch(ctx, "b", map[string]int{"u1": 1}, now))
	require.NoError(t, store.Touch(ctx, "a", map[string]int{"u1": 1}, now))
	require.NoError(t, store.Touch(ctx, "stale", map[string]int{"u1": 1}, now.Add(-time.Minute)))
	require.NoError(t, store.Touch(ctx, "c", map[string]int{"u2": 1}, now))

	got, err := store.ActiveInstances(ctx, "u1", now.Add(-45*time.Second))

	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, got)
}

func TestPresenceStore_RemoveOnlyDeletesThatInstance(t *testing.T) {
	store, _ := presenceForTest(t)
	ctx := context.Background()
	now := time.Now()
	require.NoError(t, store.Touch(ctx, "a", map[string]int{"u1": 1}, now))
	require.NoError(t, store.Touch(ctx, "b", map[string]int{"u1": 1}, now))

	require.NoError(t, store.Remove(ctx, "u1", "a"))
	require.NoError(t, store.Remove(ctx, "u1", "a"), "borrar dos veces no es un error")

	got, err := store.ActiveInstances(ctx, "u1", now.Add(-time.Minute))
	require.NoError(t, err)
	assert.Equal(t, []string{"b"}, got)
}

func TestPresenceInstancesIndexes_AreUniqueAndExpire(t *testing.T) {
	_, instances := presenceForTest(t)

	specs, err := instances.Indexes().ListSpecifications(context.Background())
	require.NoError(t, err)

	var unique, expiring bool
	for _, spec := range specs {
		if spec.Unique != nil && *spec.Unique {
			unique = true
		}
		if spec.ExpireAfterSeconds != nil && *spec.ExpireAfterSeconds == 600 {
			expiring = true
		}
	}
	assert.True(t, unique, "falta el índice único (userId, instanceId)")
	assert.True(t, expiring, "falta el TTL de 10 minutos")
}

func TestPresenceStore_ReportsTheErrorsOfACancelledContext(t *testing.T) {
	store, _ := presenceForTest(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	assert.Error(t, store.Touch(ctx, "a", map[string]int{"u1": 1}, time.Now()))
	assert.Error(t, store.Remove(ctx, "u1", "a"))
	_, err := store.ActiveInstances(ctx, "u1", time.Now())
	assert.Error(t, err)
}
