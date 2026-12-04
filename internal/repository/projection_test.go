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

func TestProjection_ServerSuspendedPreservesServerData(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	ch := domain.Channel{ID: uuid.NewString(), ServerID: serverID, Name: "general", Type: "text"}
	_, err := store.ApplyChannelCreated(context.Background(), ch, t1)
	require.NoError(t, err)
	_, err = store.ApplyMembership(context.Background(), membership(serverID, userID, domain.MembershipActive), t1)
	require.NoError(t, err)

	applied, err := store.ApplyServerSuspended(context.Background(), serverID, t2)
	require.NoError(t, err)
	assert.True(t, applied)

	suspended, err := store.IsServerSuspended(context.Background(), serverID)
	require.NoError(t, err)
	assert.True(t, suspended)
	got, err := store.Channel(context.Background(), ch.ID)
	require.NoError(t, err)
	assert.Equal(t, ch, got)
	active, err := store.IsActiveMember(context.Background(), serverID, userID)
	require.NoError(t, err)
	assert.True(t, active)

	applied, err = store.ApplyServerSuspended(context.Background(), serverID, t2)
	require.NoError(t, err)
	assert.False(t, applied, "repeated suspension is idempotent")
}

func TestProjection_ServerReactivatedEnablesAccessAndIgnoresDelayedSuspension(t *testing.T) {
	store := projectionForTest(t)
	serverID := uuid.NewString()

	applied, err := store.ApplyServerSuspended(context.Background(), serverID, t1)
	require.NoError(t, err)
	assert.True(t, applied)

	applied, err = store.ApplyServerReactivated(context.Background(), serverID, t2)
	require.NoError(t, err)
	assert.True(t, applied)
	suspended, err := store.IsServerSuspended(context.Background(), serverID)
	require.NoError(t, err)
	assert.False(t, suspended, "reactivated server must allow messages and voice")

	applied, err = store.ApplyServerSuspended(context.Background(), serverID, t1.Add(time.Second))
	require.NoError(t, err)
	assert.False(t, applied, "a delayed suspension must not supersede reactivation")
	suspended, err = store.IsServerSuspended(context.Background(), serverID)
	require.NoError(t, err)
	assert.False(t, suspended)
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
		// Con VIEW_CHANNEL: estar suscrito pide las dos cosas, así que sin el
		// permiso este test mediría otra cosa (ver
		// TestProjection_ActiveServers_RequiresViewChannel).
		_, err = store.ApplyMemberPermissions(context.Background(), m.ServerID, m.UserID, viewChannel, t1)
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

// MemberServers es la foto de los avisos: incluye los servidores donde el
// usuario no tiene VIEW_CHANNEL, y deja afuera los que abandonó.
func TestProjection_MemberServers_IncludesActiveMembershipsWithoutViewChannel(t *testing.T) {
	store := projectionForTest(t)
	userID := uuid.NewString()
	visible, hidden, left := uuid.NewString(), uuid.NewString(), uuid.NewString()

	for _, serverID := range []string{visible, hidden, left} {
		_, err := store.ApplyMembership(context.Background(), membership(serverID, userID, domain.MembershipActive), t1)
		require.NoError(t, err)
	}
	_, err := store.ApplyMemberPermissions(context.Background(), visible, userID, viewChannel, t1)
	require.NoError(t, err)
	_, err = store.ApplyMembership(context.Background(), membership(left, userID, domain.MembershipLeft), t2)
	require.NoError(t, err)

	servers, err := store.MemberServers(context.Background(), userID)

	require.NoError(t, err)
	assert.ElementsMatch(t, []string{visible, hidden}, servers)

	active, err := store.ActiveServers(context.Background(), userID)
	require.NoError(t, err)
	assert.Equal(t, []string{visible}, active, "los mensajes siguen pidiendo VIEW_CHANNEL")
}

func TestProjection_MemberServers_UnknownUser_IsEmpty(t *testing.T) {
	store := projectionForTest(t)

	servers, err := store.MemberServers(context.Background(), uuid.NewString())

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
	assert.Len(t, created, 4, "_id, {userId, status}, {serverId, roleIds} y {serverId, status}")
}

// --- Permisos (ADR-0011, SCRUM-61 paso 6) ---

const (
	viewChannel  = domain.PermissionViewChannel
	sendMessages = domain.PermissionSendMessages
)

func TestProjection_MemberPermissions_CanBeRead(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()

	applied, err := store.ApplyMemberPermissions(context.Background(), serverID, userID, viewChannel|sendMessages, t1)
	require.NoError(t, err)
	assert.True(t, applied)

	got, err := store.MemberPermissions(context.Background(), serverID, userID)
	require.NoError(t, err)
	assert.Equal(t, viewChannel|sendMessages, got)
}

func TestProjection_MemberPermissions_WithoutAnyEvent_IsZero(t *testing.T) {
	// Cero es "sin permisos", no "sin opinión": quien pregunta corta el acceso.
	store := projectionForTest(t)

	got, err := store.MemberPermissions(context.Background(), uuid.NewString(), uuid.NewString())
	require.NoError(t, err)
	assert.Zero(t, got)
}

func TestProjection_MemberPermissions_StaleEventIsIgnored(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()

	_, err := store.ApplyMemberPermissions(context.Background(), serverID, userID, viewChannel, t2)
	require.NoError(t, err)

	applied, err := store.ApplyMemberPermissions(context.Background(), serverID, userID, 0, t1)
	require.NoError(t, err)
	assert.False(t, applied, "un permissions-changed más viejo no pisa el estado más nuevo")

	got, err := store.MemberPermissions(context.Background(), serverID, userID)
	require.NoError(t, err)
	assert.Equal(t, viewChannel, got)
}

// TestProjection_PermissionsAndMembership_HaveIndependentWatermarks es la
// razón por la que cada flujo de eventos tiene su propia marca de agua. Con
// una sola compartida, el permissions-changed (más nuevo) haría ignorar el
// member.left (más viejo) que todavía no se había aplicado, y el usuario
// quedaría como miembro activo de un servidor que abandonó.
func TestProjection_PermissionsAndMembership_HaveIndependentWatermarks(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	ctx := context.Background()

	_, err := store.ApplyMembership(ctx, membership(serverID, userID, domain.MembershipActive), t1)
	require.NoError(t, err)

	// Los permisos llegan después, con su propia marca.
	_, err = store.ApplyMemberPermissions(ctx, serverID, userID, viewChannel, t2)
	require.NoError(t, err)

	// Y ahora un member.left con un occurredAt intermedio: más nuevo que el
	// joined, más viejo que el permissions-changed. Tiene que aplicarse.
	applied, err := store.ApplyMembership(ctx, membership(serverID, userID, domain.MembershipLeft), t1.Add(500*time.Millisecond))
	require.NoError(t, err)
	assert.True(t, applied, "el left no compite con la marca de los permisos")

	active, err := store.IsActiveMember(ctx, serverID, userID)
	require.NoError(t, err)
	assert.False(t, active)

	// Y los permisos quedaron en cero, porque irse los limpia (ver
	// TestProjection_LeavingClearsThePermissions). Lo que este test fija es que
	// el left se aplicó a pesar de que la marca de los permisos era más nueva:
	// con una marca compartida se habría ignorado y el usuario seguiría activo
	// en un servidor que abandonó.
	got, err := store.MemberPermissions(ctx, serverID, userID)
	require.NoError(t, err)
	assert.Zero(t, got)
}

// TestProjection_PermissionsBeforeMembership_IsApplied cubre el orden
// inverso: si el permissions-changed llega antes del member.joined, crea el
// documento sin status. El joined posterior tiene que aplicarse igual, aunque
// el documento ya exista sin su marca de agua.
func TestProjection_PermissionsBeforeMembership_IsApplied(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	ctx := context.Background()

	_, err := store.ApplyMemberPermissions(ctx, serverID, userID, viewChannel, t1)
	require.NoError(t, err)

	canView, err := store.CanViewServer(ctx, serverID, userID)
	require.NoError(t, err)
	assert.False(t, canView, "con permisos pero sin membresía todavía no es miembro")

	applied, err := store.ApplyMembership(ctx, membership(serverID, userID, domain.MembershipActive), t2)
	require.NoError(t, err)
	assert.True(t, applied, "el joined se aplica sobre el documento que crearon los permisos")

	canView, err = store.CanViewServer(ctx, serverID, userID)
	require.NoError(t, err)
	assert.True(t, canView)
}

func TestProjection_CanViewServer(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name        string
		status      domain.MembershipStatus
		permissions int64
		applyPerms  bool
		want        bool
	}{
		{name: "miembro activo con VIEW_CHANNEL", status: domain.MembershipActive, permissions: viewChannel, applyPerms: true, want: true},
		{name: "miembro activo sin VIEW_CHANNEL", status: domain.MembershipActive, permissions: sendMessages, applyPerms: true, want: false},
		{name: "miembro activo sin ningún permiso aplicado", status: domain.MembershipActive, want: false},
		{name: "ya no es miembro, aunque tenga el permiso", status: domain.MembershipLeft, permissions: viewChannel, applyPerms: true, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := projectionForTest(t)
			serverID, userID := uuid.NewString(), uuid.NewString()

			_, err := store.ApplyMembership(ctx, membership(serverID, userID, tc.status), t1)
			require.NoError(t, err)
			if tc.applyPerms {
				_, err = store.ApplyMemberPermissions(ctx, serverID, userID, tc.permissions, t1)
				require.NoError(t, err)
			}

			got, err := store.CanViewServer(ctx, serverID, userID)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestProjection_CanViewServer_WithoutMembership_IsFalse(t *testing.T) {
	store := projectionForTest(t)

	got, err := store.CanViewServer(context.Background(), uuid.NewString(), uuid.NewString())
	require.NoError(t, err)
	assert.False(t, got)
}

// TestProjection_ActiveServers_RequiresViewChannel es el otro lado del relevo:
// desuscribe en vivo a quien pierde el permiso, pero la foto con la que se
// suscribe una conexión al abrirse tiene que aplicar la misma regla, o
// cualquier reconexión vuelve a suscribir a quien no puede ver.
func TestProjection_ActiveServers_RequiresViewChannel(t *testing.T) {
	store := projectionForTest(t)
	ctx := context.Background()
	userID := uuid.NewString()

	visible, hidden, noBitmask := uuid.NewString(), uuid.NewString(), uuid.NewString()
	for _, serverID := range []string{visible, hidden, noBitmask} {
		_, err := store.ApplyMembership(ctx, membership(serverID, userID, domain.MembershipActive), t1)
		require.NoError(t, err)
	}
	_, err := store.ApplyMemberPermissions(ctx, visible, userID, viewChannel|sendMessages, t1)
	require.NoError(t, err)
	// Puede escribir pero no ver: el bit que importa acá es VIEW_CHANNEL.
	_, err = store.ApplyMemberPermissions(ctx, hidden, userID, sendMessages, t1)
	require.NoError(t, err)
	// Y a `noBitmask` no le llegó ningún permissions-changed todavía.

	servers, err := store.ActiveServers(ctx, userID)

	require.NoError(t, err)
	assert.Equal(t, []string{visible}, servers)
}

func TestProjection_ActiveServers_ExcludesServersAlreadyLeft(t *testing.T) {
	store := projectionForTest(t)
	ctx := context.Background()
	userID, serverID := uuid.NewString(), uuid.NewString()

	_, err := store.ApplyMemberPermissions(ctx, serverID, userID, viewChannel, t1)
	require.NoError(t, err)
	_, err = store.ApplyMembership(ctx, membership(serverID, userID, domain.MembershipLeft), t2)
	require.NoError(t, err)

	servers, err := store.ActiveServers(ctx, userID)

	require.NoError(t, err)
	assert.Empty(t, servers)
}

// TestProjection_LeavingClearsThePermissions cubre el reingreso: sin esto, el
// bitmask sobrevivía al left y un joined posterior dejaba al usuario con los
// permisos de antes. Si el dueño cambió el rol por defecto mientras tanto,
// quien vuelve conservaba lo viejo.
func TestProjection_LeavingClearsThePermissions(t *testing.T) {
	store := projectionForTest(t)
	ctx := context.Background()
	serverID, userID := uuid.NewString(), uuid.NewString()

	_, err := store.ApplyMembership(ctx, membership(serverID, userID, domain.MembershipActive), t1)
	require.NoError(t, err)
	_, err = store.ApplyMemberPermissions(ctx, serverID, userID, viewChannel|sendMessages, t1)
	require.NoError(t, err)

	_, err = store.ApplyMembership(ctx, membership(serverID, userID, domain.MembershipLeft), t2)
	require.NoError(t, err)

	got, err := store.MemberPermissions(ctx, serverID, userID)
	require.NoError(t, err)
	assert.Zero(t, got, "irse deja los permisos en cero")

	// Y volver no los devuelve: hace falta el permissions-changed nuevo.
	_, err = store.ApplyMembership(ctx, membership(serverID, userID, domain.MembershipActive), t2.Add(time.Second))
	require.NoError(t, err)

	active, err := store.IsActiveMember(ctx, serverID, userID)
	require.NoError(t, err)
	assert.True(t, active, "vuelve a ser miembro")

	canView, err := store.CanViewServer(ctx, serverID, userID)
	require.NoError(t, err)
	assert.False(t, canView, "pero sin acceso hasta que lleguen los permisos nuevos")

	_, err = store.ApplyMemberPermissions(ctx, serverID, userID, viewChannel, t2.Add(2*time.Second))
	require.NoError(t, err)

	canView, err = store.CanViewServer(ctx, serverID, userID)
	require.NoError(t, err)
	assert.True(t, canView)
}

func TestProjection_ServerDeleted_DeletesChannelsMembershipsAndMessages(t *testing.T) {
	client, cfg := connectForTest(t)
	db := client.Database(fmt.Sprintf("%s_test_%d", cfg.MongoDB, time.Now().UnixNano()))
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
	})
	store := repository.NewProjectionStore(db)
	messages := repository.NewMessageStore(db)
	ctx := context.Background()

	serverA := uuid.NewString()
	serverB := uuid.NewString()
	chA := domain.Channel{ID: uuid.NewString(), ServerID: serverA, Name: "general-a", Type: "text"}
	chB := domain.Channel{ID: uuid.NewString(), ServerID: serverB, Name: "general-b", Type: "text"}
	userA := uuid.NewString()
	userB := uuid.NewString()

	_, err := store.ApplyChannelCreated(ctx, chA, t1)
	require.NoError(t, err)
	_, err = store.ApplyChannelCreated(ctx, chB, t1)
	require.NoError(t, err)

	_, err = store.ApplyMembership(ctx, membership(serverA, userA, domain.MembershipActive), t1)
	require.NoError(t, err)
	_, err = store.ApplyMemberPermissions(ctx, serverA, userA, viewChannel, t1)
	require.NoError(t, err)

	_, err = store.ApplyMembership(ctx, membership(serverB, userB, domain.MembershipActive), t1)
	require.NoError(t, err)
	_, err = store.ApplyMemberPermissions(ctx, serverB, userB, viewChannel, t1)
	require.NoError(t, err)

	messageA := domain.NewMessage(domain.Message{
		ChannelID: chA.ID, ServerID: serverA, AuthorID: userA, Content: "mensaje de A",
		ClientMessageID: uuid.NewString(),
	}, t1)
	messageB := domain.NewMessage(domain.Message{
		ChannelID: chB.ID, ServerID: serverB, AuthorID: userB, Content: "mensaje de B",
		ClientMessageID: uuid.NewString(),
	}, t1)
	_, created, err := messages.Create(ctx, messageA)
	require.NoError(t, err)
	require.True(t, created)
	_, created, err = messages.Create(ctx, messageB)
	require.NoError(t, err)
	require.True(t, created)

	// Pre-verificaciones
	_, err = store.Channel(ctx, chA.ID)
	require.NoError(t, err)
	activeA, err := store.IsActiveMember(ctx, serverA, userA)
	require.NoError(t, err)
	assert.True(t, activeA)

	// Eliminar serverA
	applied, err := store.ApplyServerDeleted(ctx, serverA, t2)
	require.NoError(t, err)
	assert.True(t, applied)

	// Canales y membresías de serverA ya no existen
	_, err = store.Channel(ctx, chA.ID)
	assert.ErrorIs(t, err, domain.ErrChannelNotFound)
	activeA, err = store.IsActiveMember(ctx, serverA, userA)
	require.NoError(t, err)
	assert.False(t, activeA)
	_, err = messages.Find(ctx, chA.ID, messageA.ID)
	assert.ErrorIs(t, err, domain.ErrMessageNotFound)
	serversA, err := store.ActiveServers(ctx, userA)
	require.NoError(t, err)
	assert.NotContains(t, serversA, serverA)
	channelsA, err := store.TextChannels(ctx, []string{serverA})
	require.NoError(t, err)
	assert.Empty(t, channelsA)

	// serverB queda intacto
	gotB, err := store.Channel(ctx, chB.ID)
	require.NoError(t, err)
	assert.Equal(t, chB, gotB)
	activeB, err := store.IsActiveMember(ctx, serverB, userB)
	require.NoError(t, err)
	assert.True(t, activeB)
	gotMessageB, err := messages.Find(ctx, chB.ID, messageB.ID)
	require.NoError(t, err)
	assert.Equal(t, messageB, gotMessageB)

	// Aplicar de nuevo es idempotente y devuelve applied=false
	applied2, err := store.ApplyServerDeleted(ctx, serverA, t2.Add(time.Second))
	require.NoError(t, err)
	assert.False(t, applied2)
	deletedMembers, err := store.ServerMembers(ctx, serverA)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{userA}, deletedMembers)

	// Los eventos que estaban en vuelo no pueden revivir el servidor borrado.
	staleChannel := domain.Channel{ID: uuid.NewString(), ServerID: serverA, Name: "tarde", Type: domain.ChannelTypeText}
	applied, err = store.ApplyChannelCreated(ctx, staleChannel, t1)
	require.NoError(t, err)
	assert.False(t, applied)
	applied, err = store.ApplyMembership(ctx, membership(serverA, userA, domain.MembershipActive), t1)
	require.NoError(t, err)
	assert.False(t, applied)
	applied, err = store.ApplyMemberPermissions(ctx, serverA, userA, viewChannel, t1)
	require.NoError(t, err)
	assert.False(t, applied)
	_, err = store.Channel(ctx, staleChannel.ID)
	assert.ErrorIs(t, err, domain.ErrChannelNotFound)
	activeA, err = store.IsActiveMember(ctx, serverA, userA)
	require.NoError(t, err)
	assert.False(t, activeA)
}

// mutedUntilOf lee el silencio de un miembro a través de MemberAccess.
func mutedUntilOf(t *testing.T, store *repository.ProjectionStore, serverID, userID string) *time.Time {
	t.Helper()
	access, err := store.MemberAccess(context.Background(), serverID, userID)
	require.NoError(t, err)
	return access.MutedUntil
}

func TestProjection_MemberMute_MutedThenUnmuted_LeavesNil(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	ctx := context.Background()
	until := t1.Add(time.Hour)

	applied, err := store.ApplyMemberMute(ctx, serverID, userID, &until, t1)
	require.NoError(t, err)
	assert.True(t, applied)
	got := mutedUntilOf(t, store, serverID, userID)
	require.NotNil(t, got)
	assert.True(t, until.Equal(*got))
	assert.Equal(t, time.UTC, got.Location())

	applied, err = store.ApplyMemberMute(ctx, serverID, userID, nil, t2)
	require.NoError(t, err)
	assert.True(t, applied)
	assert.Nil(t, mutedUntilOf(t, store, serverID, userID))
}

// TestProjection_MemberMute_StaleMutedAfterNewerUnmuted_DoesNotMuteAgain es el
// CA7: unmuted no borra el campo, lo deja en null con su marca, y esa marca es
// la que frena al muted atrasado.
func TestProjection_MemberMute_StaleMutedAfterNewerUnmuted_DoesNotMuteAgain(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	ctx := context.Background()
	until := t2.Add(time.Hour)

	_, err := store.ApplyMemberMute(ctx, serverID, userID, nil, t2)
	require.NoError(t, err)

	applied, err := store.ApplyMemberMute(ctx, serverID, userID, &until, t1)
	require.NoError(t, err)

	assert.False(t, applied)
	assert.Nil(t, mutedUntilOf(t, store, serverID, userID))
}

func TestProjection_MemberMute_SameMutedTwice_SecondIsNotApplied(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	ctx := context.Background()
	until := t1.Add(time.Hour)

	first, err := store.ApplyMemberMute(ctx, serverID, userID, &until, t1)
	require.NoError(t, err)
	second, err := store.ApplyMemberMute(ctx, serverID, userID, &until, t1)
	require.NoError(t, err)

	assert.True(t, first)
	assert.False(t, second, "un duplicado tiene la misma fecha y se descarta")
}

func TestProjection_MemberMute_BeforeJoined_CreatesDocumentAndJoinedKeepsIt(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	ctx := context.Background()
	until := t2.Add(time.Hour)

	_, err := store.ApplyMemberMute(ctx, serverID, userID, &until, t1)
	require.NoError(t, err)
	access, err := store.MemberAccess(ctx, serverID, userID)
	require.NoError(t, err)
	assert.False(t, access.Active, "sin member.joined todavía no es miembro")
	require.NotNil(t, access.MutedUntil)

	// El joined es más nuevo que el muted, pero tiene otra marca: se aplica y
	// no toca mutedUntil.
	applied, err := store.ApplyMembership(ctx, membership(serverID, userID, domain.MembershipActive), t2)
	require.NoError(t, err)
	assert.True(t, applied)
	access, err = store.MemberAccess(ctx, serverID, userID)
	require.NoError(t, err)
	assert.True(t, access.Active)
	require.NotNil(t, access.MutedUntil)
	assert.True(t, until.Equal(*access.MutedUntil))
}

// TestProjection_MemberMute_SurvivesLeaving es N4: si irse borrara el
// silencio, salir y volver a entrar con una invitación lo levantaría.
func TestProjection_MemberMute_SurvivesLeavingAndJoiningAgain(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	ctx := context.Background()
	until := t2.Add(time.Hour)

	_, err := store.ApplyMembership(ctx, membership(serverID, userID, domain.MembershipActive), t1)
	require.NoError(t, err)
	_, err = store.ApplyMemberMute(ctx, serverID, userID, &until, t1)
	require.NoError(t, err)

	_, err = store.ApplyMembership(ctx, membership(serverID, userID, domain.MembershipLeft), t2)
	require.NoError(t, err)
	got := mutedUntilOf(t, store, serverID, userID)
	require.NotNil(t, got, "member.left no borra mutedUntil")
	assert.True(t, until.Equal(*got))

	_, err = store.ApplyMembership(ctx, membership(serverID, userID, domain.MembershipActive), t2.Add(time.Second))
	require.NoError(t, err)
	got = mutedUntilOf(t, store, serverID, userID)
	require.NotNil(t, got, "tampoco al volver")
	assert.True(t, until.Equal(*got))
}

// TestProjection_MemberMute_HasIndependentWatermark: un permissions-changed
// más nuevo no impide aplicar un muted más viejo.
func TestProjection_MemberMute_HasIndependentWatermark(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	ctx := context.Background()
	until := t2.Add(time.Hour)

	_, err := store.ApplyMemberPermissions(ctx, serverID, userID, viewChannel, t2)
	require.NoError(t, err)

	applied, err := store.ApplyMemberMute(ctx, serverID, userID, &until, t1)
	require.NoError(t, err)

	assert.True(t, applied, "el silencio no compite con la marca de los permisos")
	require.NotNil(t, mutedUntilOf(t, store, serverID, userID))
}

func TestProjection_MemberMute_OnDeletedServer_IsIgnored(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	ctx := context.Background()
	until := t2.Add(time.Hour)

	_, err := store.ApplyServerDeleted(ctx, serverID, t1)
	require.NoError(t, err)

	applied, err := store.ApplyMemberMute(ctx, serverID, userID, &until, t2)
	require.NoError(t, err)

	assert.False(t, applied)
	assert.Nil(t, mutedUntilOf(t, store, serverID, userID))
}
