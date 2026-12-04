package repository_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
)

const moderateMembers = domain.PermissionModerateMembers

// allPermissions es lo que community manda para el owner y para quien tiene
// ADMINISTRATOR: el bitmask ya expandido, con todos los bits.
const allPermissions int64 = 1<<16 - 1

func activeWith(t *testing.T, store *repository.ProjectionStore, serverID string, permissions int64) string {
	t.Helper()
	ctx := context.Background()
	userID := uuid.NewString()
	_, err := store.ApplyMembership(ctx, membership(serverID, userID, domain.MembershipActive), t1)
	require.NoError(t, err)
	_, err = store.ApplyMemberPermissions(ctx, serverID, userID, permissions, t1)
	require.NoError(t, err)
	return userID
}

func TestMembersWithPermissionIncludesOwnerAndAdministrator(t *testing.T) {
	store := projectionForTest(t)
	serverID := uuid.NewString()
	owner := activeWith(t, store, serverID, allPermissions)
	moderator := activeWith(t, store, serverID, viewChannel|moderateMembers)

	got, err := store.MembersWithPermission(context.Background(), serverID, moderateMembers)

	require.NoError(t, err)
	assert.ElementsMatch(t, []string{owner, moderator}, got)
}

func TestMembersWithPermissionExcludesMembersWithoutBitAndLeft(t *testing.T) {
	store := projectionForTest(t)
	ctx := context.Background()
	serverID := uuid.NewString()
	activeWith(t, store, serverID, viewChannel|sendMessages)
	gone := activeWith(t, store, serverID, viewChannel|moderateMembers)
	_, err := store.ApplyMembership(ctx, membership(serverID, gone, domain.MembershipLeft), t2)
	require.NoError(t, err)
	activeWith(t, store, uuid.NewString(), moderateMembers)

	got, err := store.MembersWithPermission(ctx, serverID, moderateMembers)

	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestMembersWithPermissionFiltersByTheGivenBit(t *testing.T) {
	store := projectionForTest(t)
	ctx := context.Background()
	serverID := uuid.NewString()
	owner := activeWith(t, store, serverID, allPermissions)
	viewer := activeWith(t, store, serverID, viewChannel|domain.PermissionViewAuditLog)
	activeWith(t, store, serverID, viewChannel|moderateMembers)
	gone := activeWith(t, store, serverID, domain.PermissionViewAuditLog)
	_, err := store.ApplyMembership(ctx, membership(serverID, gone, domain.MembershipLeft), t2)
	require.NoError(t, err)

	got, err := store.MembersWithPermission(ctx, serverID, domain.PermissionViewAuditLog)

	require.NoError(t, err)
	assert.ElementsMatch(t, []string{owner, viewer}, got)
}

func TestServerDeletedRemovesReportSnapshots(t *testing.T) {
	client, cfg := connectForTest(t)
	db := client.Database(fmt.Sprintf("%s_test_%d", cfg.MongoDB, time.Now().UnixNano()))
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
	})
	store := repository.NewProjectionStore(db)
	snapshots := repository.NewReportSnapshotStore(db)
	ctx := context.Background()
	deleted, kept := uuid.NewString(), uuid.NewString()
	message := uuid.NewString()
	for _, serverID := range []string{deleted, kept} {
		require.NoError(t, snapshots.Save(ctx, domain.ReportSnapshot{
			ReportID: uuid.NewString(), ServerID: serverID, ChannelID: uuid.NewString(),
			MessageID: message, Status: domain.SnapshotInvalid, CapturedAt: t1,
		}))
	}

	_, err := store.ApplyServerDeleted(ctx, deleted, t2)
	require.NoError(t, err)

	gone, err := snapshots.ByMessages(ctx, deleted, []string{message})
	require.NoError(t, err)
	assert.Empty(t, gone, "the copies of a deleted server are deleted with it")
	still, err := snapshots.ByMessages(ctx, kept, []string{message})
	require.NoError(t, err)
	assert.Len(t, still, 1, "the copies of other servers stay")
}
