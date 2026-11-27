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

	"github.com/Discordia-Grupo-16/discordia-chat/internal/presence"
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

	require.NoError(t, store.Touch(ctx, "a", map[string]int{"u1": 1, "u2": 1}, nil, first))
	require.NoError(t, store.Touch(ctx, "a", map[string]int{"u1": 2}, nil, second))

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

	assert.NoError(t, store.Touch(context.Background(), "a", nil, nil, time.Now()))
}

func TestPresenceStore_ActiveInstancesIgnoresStaleHeartbeats(t *testing.T) {
	store, _ := presenceForTest(t)
	ctx := context.Background()
	now := time.Now()
	require.NoError(t, store.Touch(ctx, "b", map[string]int{"u1": 1}, nil, now))
	require.NoError(t, store.Touch(ctx, "a", map[string]int{"u1": 1}, nil, now))
	require.NoError(t, store.Touch(ctx, "stale", map[string]int{"u1": 1}, nil, now.Add(-time.Minute)))
	require.NoError(t, store.Touch(ctx, "c", map[string]int{"u2": 1}, nil, now))

	got, err := store.ActiveInstances(ctx, []string{"u1", "u3"}, now.Add(-45*time.Second))

	require.NoError(t, err)
	assert.Equal(t, map[string][]presence.Instance{"u1": {{ID: "a"}, {ID: "b"}}}, got)
}

func TestPresenceStore_RemoveOnlyDeletesThatInstance(t *testing.T) {
	store, _ := presenceForTest(t)
	ctx := context.Background()
	now := time.Now()
	require.NoError(t, store.Touch(ctx, "a", map[string]int{"u1": 1}, nil, now))
	require.NoError(t, store.Touch(ctx, "b", map[string]int{"u1": 1}, nil, now))

	require.NoError(t, store.Remove(ctx, "u1", "a"))
	require.NoError(t, store.Remove(ctx, "u1", "a"), "borrar dos veces no es un error")

	got, err := store.ActiveInstances(ctx, []string{"u1"}, now.Add(-time.Minute))
	require.NoError(t, err)
	assert.Equal(t, []presence.Instance{{ID: "b"}}, got["u1"])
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

	assert.Error(t, store.Touch(ctx, "a", map[string]int{"u1": 1}, nil, time.Now()))
	assert.Error(t, store.Remove(ctx, "u1", "a"))
	_, err := store.ActiveInstances(ctx, []string{"u1"}, time.Now())
	assert.Error(t, err)
	_, err = store.States(ctx, []string{"u1"})
	assert.Error(t, err)
	_, err = store.SetStatus(ctx, "u1", presence.StatusOnline, time.Now())
	assert.Error(t, err)
	assert.Error(t, store.SetManual(ctx, "u1", presence.ManualDND, time.Now()))
	assert.Error(t, store.Forget(ctx, "u1", time.Now()))
	_, err = store.Visible(ctx)
	assert.Error(t, err)
}

func TestPresenceStore_SetStatusChangesOnlyOnce(t *testing.T) {
	store, _ := presenceForTest(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)

	changed, err := store.SetStatus(ctx, "u1", presence.StatusOffline, now)
	require.NoError(t, err)
	assert.False(t, changed, "sin documento ya está desconectado")

	changed, err = store.SetStatus(ctx, "u1", presence.StatusOnline, now)
	require.NoError(t, err)
	assert.True(t, changed)
	changed, err = store.SetStatus(ctx, "u1", presence.StatusOnline, now.Add(time.Second))
	require.NoError(t, err)
	assert.False(t, changed)

	states, err := store.States(ctx, []string{"u1", "u2"})
	require.NoError(t, err)
	require.Len(t, states, 1)
	assert.Equal(t, presence.StatusOnline, states["u1"].Status)
	assert.True(t, now.Equal(states["u1"].UpdatedAt))
}

func TestPresenceStore_TouchSavesWhoIsIdle(t *testing.T) {
	store, _ := presenceForTest(t)
	ctx := context.Background()
	now := time.Now()
	connections := map[string]int{"u1": 1, "u2": 1}

	require.NoError(t, store.Touch(ctx, "a", connections, map[string]bool{"u1": true}, now))
	active, err := store.ActiveInstances(ctx, []string{"u1", "u2"}, now.Add(-time.Minute))
	require.NoError(t, err)
	assert.True(t, active["u1"][0].Idle)
	assert.False(t, active["u2"][0].Idle)

	require.NoError(t, store.Touch(ctx, "a", connections, nil, now))
	active, err = store.ActiveInstances(ctx, []string{"u1"}, now.Add(-time.Minute))
	require.NoError(t, err)
	assert.False(t, active["u1"][0].Idle, "volver deja de contar como inactivo")
}

func TestPresenceStore_SetManualKeepsThePublishedStatus(t *testing.T) {
	store, _ := presenceForTest(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)

	require.NoError(t, store.SetManual(ctx, "u1", presence.ManualDND, now))
	states, err := store.States(ctx, []string{"u1"})
	require.NoError(t, err)
	assert.Equal(t, presence.ManualDND, states["u1"].Manual)
	assert.Equal(t, presence.StatusOffline, states["u1"].Status)

	_, err = store.SetStatus(ctx, "u1", presence.StatusDND, now)
	require.NoError(t, err)
	require.NoError(t, store.SetManual(ctx, "u1", presence.ManualNone, now.Add(time.Second)))
	states, err = store.States(ctx, []string{"u1"})
	require.NoError(t, err)
	assert.Equal(t, presence.ManualNone, states["u1"].Manual)
	assert.Equal(t, presence.StatusDND, states["u1"].Status)
	assert.True(t, now.Equal(states["u1"].UpdatedAt))
}

func TestPresenceStore_ConcurrentSweepsHaveOneWinner(t *testing.T) {
	store, _ := presenceForTest(t)
	ctx := context.Background()
	_, err := store.SetStatus(ctx, "u1", presence.StatusOnline, time.Now())
	require.NoError(t, err)

	results := make(chan bool, 8)
	for range cap(results) {
		go func() {
			changed, err := store.SetStatus(ctx, "u1", presence.StatusOffline, time.Now())
			assert.NoError(t, err)
			results <- changed
		}()
	}
	winners := 0
	for range cap(results) {
		if <-results {
			winners++
		}
	}
	assert.Equal(t, 1, winners)
}

func TestPresenceStore_ForgottenStatusIsStillVisible(t *testing.T) {
	store, _ := presenceForTest(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	_, err := store.SetStatus(ctx, "u1", presence.StatusOnline, now)
	require.NoError(t, err)

	require.NoError(t, store.Forget(ctx, "u1", now.Add(time.Second)), "otro instante: no toca nada")
	states, err := store.States(ctx, []string{"u1"})
	require.NoError(t, err)
	assert.Equal(t, presence.StatusOnline, states["u1"].Status)

	require.NoError(t, store.Forget(ctx, "u1", now))
	states, err = store.States(ctx, []string{"u1"})
	require.NoError(t, err)
	assert.Empty(t, states["u1"].Status)
	visible, err := store.Visible(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"u1"}, visible)
}
