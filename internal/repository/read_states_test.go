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

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
)

// readStateStoreForTest arma un ReadStateStore sobre una base propia del test,
// con los índices de producción, y la borra al terminar.
func readStateStoreForTest(t *testing.T) *repository.ReadStateStore {
	t.Helper()

	client, cfg := connectForTest(t)
	db := client.Database(fmt.Sprintf("%s_test_%d", cfg.MongoDB, time.Now().UnixNano()))
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
	})
	require.NoError(t, repository.EnsureIndexes(context.Background(), db, repository.IndexSpecs{
		repository.ReadStatesCollection: repository.ReadStatesIndexes(),
	}))
	return repository.NewReadStateStore(db)
}

func readState(userID, channelID, messageID string, at time.Time) domain.ReadState {
	return domain.ReadState{
		UserID:            userID,
		ChannelID:         channelID,
		ServerID:          "0b9a3f57-2a71-4c1e-8f2a-7c1d4b2e9c10",
		LastReadMessageID: messageID,
		LastReadAt:        at,
	}
}

func TestReadStateStore_Advance_CreatesTheStateTheFirstTime(t *testing.T) {
	store := readStateStoreForTest(t)
	user, channel := uuid.NewString(), uuid.NewString()
	want := readState(user, channel, uuid.NewString(), t1)

	got, applied, err := store.Advance(context.Background(), want)

	require.NoError(t, err)
	assert.True(t, applied, "got = not applied, want applied: there was nothing saved to be ahead of")
	assert.Equal(t, want, got)

	saved, err := store.ListByUser(context.Background(), user)
	require.NoError(t, err)
	assert.Equal(t, []domain.ReadState{want}, saved)
}

func TestReadStateStore_Advance_MovesForward(t *testing.T) {
	store := readStateStoreForTest(t)
	user, channel := uuid.NewString(), uuid.NewString()
	_, _, err := store.Advance(context.Background(), readState(user, channel, uuid.NewString(), t1))
	require.NoError(t, err)
	newer := readState(user, channel, uuid.NewString(), t2)

	got, applied, err := store.Advance(context.Background(), newer)

	require.NoError(t, err)
	assert.True(t, applied)
	assert.Equal(t, newer, got)
}

// Un PUT que llega tarde (reintento, o la otra pestaña) no puede devolver un
// canal leído a "no leído".
func TestReadStateStore_Advance_DoesNotGoBack(t *testing.T) {
	store := readStateStoreForTest(t)
	user, channel := uuid.NewString(), uuid.NewString()
	newer := readState(user, channel, uuid.NewString(), t2)
	_, _, err := store.Advance(context.Background(), newer)
	require.NoError(t, err)

	got, applied, err := store.Advance(context.Background(), readState(user, channel, uuid.NewString(), t1))

	require.NoError(t, err)
	assert.False(t, applied, "got = applied, want not applied: an older read must not undo a newer one")
	assert.Equal(t, newer, got, "got = the request, want the state that is already saved (it is what the caller answers with)")
}

func TestReadStateStore_Advance_SameMessageIsNotApplied(t *testing.T) {
	store := readStateStoreForTest(t)
	user, channel := uuid.NewString(), uuid.NewString()
	state := readState(user, channel, uuid.NewString(), t1)
	_, _, err := store.Advance(context.Background(), state)
	require.NoError(t, err)

	got, applied, err := store.Advance(context.Background(), state)

	require.NoError(t, err)
	assert.False(t, applied, "got = applied, want not applied: a repeated PUT must not publish an event")
	assert.Equal(t, state, got)
}

func TestReadStateStore_Advance_SameInstantBreaksTheTieByID(t *testing.T) {
	store := readStateStoreForTest(t)
	user, channel := uuid.NewString(), uuid.NewString()
	low := readState(user, channel, "00000000-0000-4000-8000-000000000001", t1)
	high := readState(user, channel, "00000000-0000-4000-8000-000000000002", t1)
	_, _, err := store.Advance(context.Background(), low)
	require.NoError(t, err)

	_, applied, err := store.Advance(context.Background(), high)
	require.NoError(t, err)
	assert.True(t, applied, "got = not applied, want applied: same createdAt, higher id comes later in the history")

	got, applied, err := store.Advance(context.Background(), low)
	require.NoError(t, err)
	assert.False(t, applied)
	assert.Equal(t, high, got)
}

func TestReadStateStore_Advance_TruncatesToMilliseconds(t *testing.T) {
	store := readStateStoreForTest(t)
	user, channel := uuid.NewString(), uuid.NewString()
	withNanos := readState(user, channel, uuid.NewString(), t1.Add(123456789*time.Nanosecond))

	got, _, err := store.Advance(context.Background(), withNanos)
	require.NoError(t, err)

	saved, err := store.ListByUser(context.Background(), user)
	require.NoError(t, err)
	require.Len(t, saved, 1)
	assert.Equal(t, saved[0], got, "got = a value that differs from what is read back, want the same: Mongo keeps milliseconds")
}

// Dos instancias (o dos pestañas) marcando el mismo canal a la vez, con el
// documento todavía sin crear. Ninguna puede fallar y tiene que ganar el más
// nuevo, sea cual sea el orden en que lleguen.
func TestReadStateStore_Advance_ConcurrentFirstWritesKeepTheNewest(t *testing.T) {
	store := readStateStoreForTest(t)
	user, channel := uuid.NewString(), uuid.NewString()
	const writers = 8

	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := store.Advance(context.Background(),
				readState(user, channel, uuid.NewString(), t1.Add(time.Duration(i)*time.Second)))
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err, "a lost race on the first insert must not surface as an error")
	}
	saved, err := store.ListByUser(context.Background(), user)
	require.NoError(t, err)
	require.Len(t, saved, 1)
	assert.True(t, saved[0].LastReadAt.Equal(t1.Add((writers-1)*time.Second)),
		"got = %s, want the newest write to win", saved[0].LastReadAt)
}

func TestReadStateStore_ListByUser_OnlyReturnsThatUsersStates(t *testing.T) {
	store := readStateStoreForTest(t)
	me, other := uuid.NewString(), uuid.NewString()
	mine := readState(me, uuid.NewString(), uuid.NewString(), t1)
	_, _, err := store.Advance(context.Background(), mine)
	require.NoError(t, err)
	_, _, err = store.Advance(context.Background(), readState(other, uuid.NewString(), uuid.NewString(), t1))
	require.NoError(t, err)

	got, err := store.ListByUser(context.Background(), me)

	require.NoError(t, err)
	assert.Equal(t, []domain.ReadState{mine}, got)
}

func TestReadStateStore_AdvanceMany_OnlyReturnsWhatMoved(t *testing.T) {
	store := readStateStoreForTest(t)
	user := uuid.NewString()
	behind, current, ahead, fresh := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	for ch, at := range map[string]time.Time{behind: t1, current: t2, ahead: t2.Add(time.Hour)} {
		_, _, err := store.Advance(context.Background(), readState(user, ch, uuid.NewString(), at))
		require.NoError(t, err)
	}
	moves := []domain.ReadState{
		readState(user, behind, uuid.NewString(), t2),  // avanza
		readState(user, current, uuid.NewString(), t1), // más viejo que lo guardado
		readState(user, ahead, uuid.NewString(), t2),   // más viejo que lo guardado
		readState(user, fresh, uuid.NewString(), t1),   // nunca marcado
	}

	changed, err := store.AdvanceMany(context.Background(), user, moves)

	require.NoError(t, err)
	byChannel := map[string]domain.ReadState{}
	for _, c := range changed {
		byChannel[c.ChannelID] = c
	}
	assert.Len(t, changed, 2, "got = %d changed states, want only the channel that was behind and the one never marked", len(changed))
	assert.Contains(t, byChannel, behind)
	assert.Contains(t, byChannel, fresh)

	saved, err := store.ListByUser(context.Background(), user)
	require.NoError(t, err)
	bySaved := map[string]domain.ReadState{}
	for _, s := range saved {
		bySaved[s.ChannelID] = s
	}
	assert.Equal(t, moves[0], bySaved[behind])
	assert.True(t, bySaved[ahead].LastReadAt.Equal(t2.Add(time.Hour)),
		"got = %s, want the newer saved read to survive a read-all computed from an older last message", bySaved[ahead].LastReadAt)
	assert.True(t, bySaved[current].LastReadAt.Equal(t2))
}

func TestReadStateStore_AdvanceMany_NothingToMoveWritesNothing(t *testing.T) {
	store := readStateStoreForTest(t)
	user, channel := uuid.NewString(), uuid.NewString()
	state := readState(user, channel, uuid.NewString(), t1)
	_, _, err := store.Advance(context.Background(), state)
	require.NoError(t, err)

	changed, err := store.AdvanceMany(context.Background(), user, []domain.ReadState{state})

	require.NoError(t, err)
	assert.Empty(t, changed, "got = changed states, want none: read-all is idempotent and must not publish when nothing moved")
}

func TestReadStateStore_AdvanceMany_IgnoresStatesOfAnotherUser(t *testing.T) {
	store := readStateStoreForTest(t)
	me, other := uuid.NewString(), uuid.NewString()
	channel := uuid.NewString()
	// UserID viene del caller de confianza, no del contenido de states.
	changed, err := store.AdvanceMany(context.Background(), me,
		[]domain.ReadState{readState(other, channel, uuid.NewString(), t1)})
	require.NoError(t, err)
	require.Len(t, changed, 1)

	assert.Equal(t, me, changed[0].UserID, "got = another user's id, want the authenticated one: read-all must not write for someone else")
	theirs, err := store.ListByUser(context.Background(), other)
	require.NoError(t, err)
	assert.Empty(t, theirs)
}
