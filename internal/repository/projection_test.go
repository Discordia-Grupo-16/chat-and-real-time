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

var (
	t1 = time.Date(2026, 9, 21, 12, 0, 0, 0, time.UTC)
	t2 = t1.Add(time.Second)
)

// projectionForTest arma una ProjectionStore sobre una base propia del test
// y la borra al terminar. Se salta si no hay un Mongo alcanzable.
func projectionForTest(t *testing.T) *repository.ProjectionStore {
	t.Helper()

	client, cfg := connectForTest(t)
	db := client.Database(fmt.Sprintf("%s_test_%d", cfg.MongoDB, time.Now().UnixNano()))
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
	})
	return repository.NewProjectionStore(db)
}

func testChannel() domain.Channel {
	return domain.Channel{ID: uuid.NewString(), ServerID: uuid.NewString(), Name: "general", Type: "text"}
}

func membership(serverID, userID string, status domain.MembershipStatus) domain.Membership {
	return domain.Membership{ServerID: serverID, UserID: userID, Status: status}
}

func TestProjection_ChannelCreated_CanBeRead(t *testing.T) {
	store := projectionForTest(t)
	ch := testChannel()

	applied, err := store.ApplyChannelCreated(context.Background(), ch, t1)
	require.NoError(t, err)
	assert.True(t, applied)

	got, err := store.Channel(context.Background(), ch.ID)
	require.NoError(t, err)
	assert.Equal(t, ch, got)
}

func TestProjection_UnknownChannel_IsNotFound(t *testing.T) {
	store := projectionForTest(t)

	_, err := store.Channel(context.Background(), uuid.NewString())

	assert.ErrorIs(t, err, domain.ErrChannelNotFound)
}

func TestProjection_DeletedChannel_IsNotFound(t *testing.T) {
	store := projectionForTest(t)
	ch := testChannel()
	_, err := store.ApplyChannelCreated(context.Background(), ch, t1)
	require.NoError(t, err)

	applied, err := store.ApplyChannelDeleted(context.Background(), ch.ID, t2)
	require.NoError(t, err)
	assert.True(t, applied)

	_, err = store.Channel(context.Background(), ch.ID)
	assert.ErrorIs(t, err, domain.ErrChannelNotFound)
}

func TestProjection_DeletedBeforeCreated_StaysDeleted(t *testing.T) {
	store := projectionForTest(t)
	ch := testChannel()

	_, err := store.ApplyChannelDeleted(context.Background(), ch.ID, t2)
	require.NoError(t, err)
	applied, err := store.ApplyChannelCreated(context.Background(), ch, t1)
	require.NoError(t, err)

	assert.False(t, applied, "el created es más viejo que el deleted que ya se aplicó")
	_, err = store.Channel(context.Background(), ch.ID)
	assert.ErrorIs(t, err, domain.ErrChannelNotFound)
}

func TestProjection_MemberJoined_IsActiveMember(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()

	applied, err := store.ApplyMembership(context.Background(), membership(serverID, userID, domain.MembershipActive), t1)
	require.NoError(t, err)
	assert.True(t, applied)

	member, err := store.IsActiveMember(context.Background(), serverID, userID)
	require.NoError(t, err)
	assert.True(t, member)

	other, err := store.IsActiveMember(context.Background(), uuid.NewString(), userID)
	require.NoError(t, err)
	assert.False(t, other, "ser miembro de un servidor no habilita a otro")
}

func TestProjection_MemberLeft_IsNoLongerMember(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	_, err := store.ApplyMembership(context.Background(), membership(serverID, userID, domain.MembershipActive), t1)
	require.NoError(t, err)

	_, err = store.ApplyMembership(context.Background(), membership(serverID, userID, domain.MembershipLeft), t2)
	require.NoError(t, err)

	member, err := store.IsActiveMember(context.Background(), serverID, userID)
	require.NoError(t, err)
	assert.False(t, member)
}

// El caso que motiva lastEventAt: sin él, un left que llega antes que su
// joined deja al usuario como miembro para siempre.
func TestProjection_LeftBeforeJoined_UserIsNotMember(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()

	_, err := store.ApplyMembership(context.Background(), membership(serverID, userID, domain.MembershipLeft), t2)
	require.NoError(t, err)
	applied, err := store.ApplyMembership(context.Background(), membership(serverID, userID, domain.MembershipActive), t1)
	require.NoError(t, err)

	assert.False(t, applied)
	member, err := store.IsActiveMember(context.Background(), serverID, userID)
	require.NoError(t, err)
	assert.False(t, member)
}

func TestProjection_RepeatedEvent_IsNotAppliedTwice(t *testing.T) {
	store := projectionForTest(t)
	ch := testChannel()

	first, err := store.ApplyChannelCreated(context.Background(), ch, t1)
	require.NoError(t, err)
	second, err := store.ApplyChannelCreated(context.Background(), ch, t1)
	require.NoError(t, err)

	assert.True(t, first)
	assert.False(t, second, "mismo occurredAt: at-least-once entregó el mismo evento dos veces")
}

func TestProjection_RejoinAfterLeaving_IsMemberAgain(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()

	for i, status := range []domain.MembershipStatus{domain.MembershipActive, domain.MembershipLeft, domain.MembershipActive} {
		_, err := store.ApplyMembership(context.Background(), membership(serverID, userID, status), t1.Add(time.Duration(i)*time.Second))
		require.NoError(t, err)
	}

	member, err := store.IsActiveMember(context.Background(), serverID, userID)
	require.NoError(t, err)
	assert.True(t, member)
}

// Dos instancias aplicando a la vez el joined y el left de una membresía que
// todavía no existe: las dos intentan el upsert y una pierde por clave
// duplicada. Si la que pierde es el left (el más nuevo), el reintento sin
// upsert lo tiene que aplicar igual.
func TestProjection_ConcurrentFirstEvents_NewestWins(t *testing.T) {
	store := projectionForTest(t)
	serverID := uuid.NewString()

	for i := 0; i < 20; i++ {
		userID := uuid.NewString()
		var wg sync.WaitGroup
		errs := make(chan error, 2)
		for _, ev := range []struct {
			status domain.MembershipStatus
			at     time.Time
		}{{domain.MembershipActive, t1}, {domain.MembershipLeft, t2}} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := store.ApplyMembership(context.Background(), membership(serverID, userID, ev.status), ev.at)
				errs <- err
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}

		member, err := store.IsActiveMember(context.Background(), serverID, userID)
		require.NoError(t, err)
		require.False(t, member, "iteración %d: el left es más nuevo y tiene que ganar sin importar quién insertó primero", i)
	}
}

func TestProjection_ActiveServers_ReturnsOnlyActiveMembershipsOfTheUser(t *testing.T) {
	store := projectionForTest(t)
	userID := uuid.NewString()
	joined, left, otherUsers := uuid.NewString(), uuid.NewString(), uuid.NewString()

	for _, m := range []domain.Membership{
		membership(joined, userID, domain.MembershipActive),
		membership(left, userID, domain.MembershipActive),
		membership(otherUsers, uuid.NewString(), domain.MembershipActive),
	} {
		_, err := store.ApplyMembership(context.Background(), m, t1)
		require.NoError(t, err)
	}
	_, err := store.ApplyMembership(context.Background(), membership(left, userID, domain.MembershipLeft), t2)
	require.NoError(t, err)

	servers, err := store.ActiveServers(context.Background(), userID)

	require.NoError(t, err)
	assert.Equal(t, []string{joined}, servers)
}

func TestProjection_ActiveServers_UnknownUser_IsEmpty(t *testing.T) {
	store := projectionForTest(t)

	servers, err := store.ActiveServers(context.Background(), uuid.NewString())

	require.NoError(t, err)
	assert.Empty(t, servers)
}

func TestMembershipsIndexes_AreCreatedIdempotently(t *testing.T) {
	client, cfg := connectForTest(t)
	db := client.Database(fmt.Sprintf("%s_test_%d", cfg.MongoDB, time.Now().UnixNano()))
	t.Cleanup(func() { _ = db.Drop(context.Background()) })
	specs := repository.IndexSpecs{repository.MembershipsCollection: repository.MembershipsIndexes()}

	require.NoError(t, repository.EnsureIndexes(context.Background(), db, specs))
	require.NoError(t, repository.EnsureIndexes(context.Background(), db, specs))

	created, err := db.Collection(repository.MembershipsCollection).Indexes().ListSpecifications(context.Background())
	require.NoError(t, err)
	assert.Len(t, created, 2, "_id más {userId, status}")
}
