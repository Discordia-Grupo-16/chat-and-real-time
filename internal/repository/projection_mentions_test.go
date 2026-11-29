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

const viewAndSend = viewChannel | sendMessages

// joinWithAccess deja a userID como miembro activo de serverID con esos
// permisos y roles, como lo dejarían un member.joined y un permissions-changed.
func joinWithAccess(t *testing.T, store interface {
	ApplyMembership(context.Context, domain.Membership, time.Time) (bool, error)
	ApplyMemberAccess(context.Context, string, string, int64, *[]string, time.Time) (bool, error)
}, serverID, userID string, permissions int64, roles []string, joinedAt time.Time) {
	t.Helper()
	_, err := store.ApplyMembership(context.Background(), membership(serverID, userID, domain.MembershipActive), joinedAt)
	require.NoError(t, err)
	_, err = store.ApplyMemberAccess(context.Background(), serverID, userID, permissions, &roles, joinedAt)
	require.NoError(t, err)
}

func TestProjection_MentionContext_HasTheRolesAndTheJoinDate(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	joinWithAccess(t, store, serverID, userID, viewAndSend, []string{roleMod, roleOther}, t1)

	got, err := store.MentionContext(context.Background(), userID)

	require.NoError(t, err)
	require.Contains(t, got, serverID)
	assert.ElementsMatch(t, []string{roleMod, roleOther}, got[serverID].RoleIDs)
	require.NotNil(t, got[serverID].JoinedAt)
	assert.True(t, got[serverID].JoinedAt.Equal(t1), "got joinedAt = %v, want %v", got[serverID].JoinedAt, t1)
}

func TestProjection_MentionContext_RejoiningMovesTheJoinDate(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	joinWithAccess(t, store, serverID, userID, viewAndSend, nil, t1)
	_, err := store.ApplyMembership(context.Background(), membership(serverID, userID, domain.MembershipLeft), t1.Add(time.Hour))
	require.NoError(t, err)

	rejoined := t1.Add(2 * time.Hour)
	_, err = store.ApplyMembership(context.Background(), membership(serverID, userID, domain.MembershipActive), rejoined)
	require.NoError(t, err)
	_, err = store.ApplyMemberAccess(context.Background(), serverID, userID, viewAndSend, &[]string{}, rejoined)
	require.NoError(t, err)

	got, err := store.MentionContext(context.Background(), userID)

	require.NoError(t, err)
	require.NotNil(t, got[serverID].JoinedAt)
	assert.True(t, got[serverID].JoinedAt.Equal(rejoined), "an @everyone from when the user was out must not count: got %v, want %v", got[serverID].JoinedAt, rejoined)
}

func TestProjection_MentionContext_LeavingHidesTheServer(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	joinWithAccess(t, store, serverID, userID, viewAndSend, nil, t1)
	_, err := store.ApplyMembership(context.Background(), membership(serverID, userID, domain.MembershipLeft), t2)
	require.NoError(t, err)

	got, err := store.MentionContext(context.Background(), userID)

	require.NoError(t, err)
	assert.NotContains(t, got, serverID)
}

func TestProjection_MentionContext_OnlyServersTheUserCanSee(t *testing.T) {
	store := projectionForTest(t)
	userID := uuid.NewString()
	visible, hidden := uuid.NewString(), uuid.NewString()
	joinWithAccess(t, store, visible, userID, viewAndSend, nil, t1)
	joinWithAccess(t, store, hidden, userID, sendMessages, nil, t1)

	got, err := store.MentionContext(context.Background(), userID)

	require.NoError(t, err)
	assert.Contains(t, got, visible)
	assert.NotContains(t, got, hidden, "same rule as ActiveServers: without VIEW_CHANNEL the server does not count")
}

func TestProjection_MentionContext_MembershipFromBeforeSCRUM47HasNoJoinDateNorRoles(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	_, err := store.ApplyMembership(context.Background(), membership(serverID, userID, domain.MembershipActive), t1)
	require.NoError(t, err)
	_, err = store.ApplyMemberPermissions(context.Background(), serverID, userID, viewAndSend, t1)
	require.NoError(t, err)

	got, err := store.MentionContext(context.Background(), userID)

	require.NoError(t, err)
	require.Contains(t, got, serverID)
	assert.NotNil(t, got[serverID].RoleIDs, "no roles is an empty list, never nil")
	assert.Empty(t, got[serverID].RoleIDs)
}

func TestProjection_ApplyMemberAccess_EventWithoutRoleIDsKeepsTheStoredOnes(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	joinWithAccess(t, store, serverID, userID, viewAndSend, []string{roleMod}, t1)

	// Un permissions-changed publicado antes de SCRUM-47 no trae roleIds.
	applied, err := store.ApplyMemberPermissions(context.Background(), serverID, userID, viewChannel, t2)
	require.NoError(t, err)
	require.True(t, applied)

	got, err := store.MentionContext(context.Background(), userID)
	require.NoError(t, err)
	assert.Equal(t, []string{roleMod}, got[serverID].RoleIDs, "a missing field is not 'no roles'")
	perms, err := store.MemberPermissions(context.Background(), serverID, userID)
	require.NoError(t, err)
	assert.Equal(t, viewChannel, perms, "the permissions of that event were applied")
}

func TestProjection_ApplyMemberAccess_EmptyRoleIDsReplacesTheStoredOnes(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	joinWithAccess(t, store, serverID, userID, viewAndSend, []string{roleMod}, t1)

	_, err := store.ApplyMemberAccess(context.Background(), serverID, userID, viewAndSend, &[]string{}, t2)
	require.NoError(t, err)

	got, err := store.MentionContext(context.Background(), userID)
	require.NoError(t, err)
	assert.Empty(t, got[serverID].RoleIDs, "the member lost the role: an empty list is information")
}

func TestProjection_ApplyMemberAccess_OldEventDoesNotOverwriteNewerRoles(t *testing.T) {
	store := projectionForTest(t)
	serverID, userID := uuid.NewString(), uuid.NewString()
	joinWithAccess(t, store, serverID, userID, viewAndSend, nil, t1)
	_, err := store.ApplyMemberAccess(context.Background(), serverID, userID, viewAndSend, &[]string{roleMod}, t2)
	require.NoError(t, err)

	applied, err := store.ApplyMemberAccess(context.Background(), serverID, userID, viewAndSend, &[]string{roleOther}, t1.Add(500*time.Millisecond))

	require.NoError(t, err)
	assert.False(t, applied)
	got, err := store.MentionContext(context.Background(), userID)
	require.NoError(t, err)
	assert.Equal(t, []string{roleMod}, got[serverID].RoleIDs, "roles and permissions travel together, with the same watermark")
}

func TestProjection_MentionTargets_UsersMustBeActiveMembersWhoCanView(t *testing.T) {
	store := projectionForTest(t)
	serverID := uuid.NewString()
	member, noView, gone, stranger := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	joinWithAccess(t, store, serverID, member, viewAndSend, nil, t1)
	joinWithAccess(t, store, serverID, noView, sendMessages, nil, t1)
	joinWithAccess(t, store, serverID, gone, viewAndSend, nil, t1)
	_, err := store.ApplyMembership(context.Background(), membership(serverID, gone, domain.MembershipLeft), t2)
	require.NoError(t, err)

	visible, roleMembers, err := store.MentionTargets(context.Background(), serverID, []string{member, noView, gone, stranger}, nil)

	require.NoError(t, err)
	assert.Equal(t, map[string]bool{member: true}, visible,
		"mentioning someone who cannot see the channel, who left or who is not a member stays as text")
	assert.Empty(t, roleMembers)
}

func TestProjection_MentionTargets_UserOfAnotherServerDoesNotCount(t *testing.T) {
	store := projectionForTest(t)
	serverID, other := uuid.NewString(), uuid.NewString()
	user := uuid.NewString()
	joinWithAccess(t, store, other, user, viewAndSend, nil, t1)

	visible, _, err := store.MentionTargets(context.Background(), serverID, []string{user}, nil)

	require.NoError(t, err)
	assert.Empty(t, visible)
}

func TestProjection_MentionTargets_RoleMembersWhoCanView(t *testing.T) {
	store := projectionForTest(t)
	serverID := uuid.NewString()
	withRole, withBoth, withOther, noRole, noView, gone := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	joinWithAccess(t, store, serverID, withRole, viewAndSend, []string{roleMod}, t1)
	joinWithAccess(t, store, serverID, withBoth, viewAndSend, []string{roleMod, roleOther}, t1)
	joinWithAccess(t, store, serverID, withOther, viewAndSend, []string{roleOther}, t1)
	joinWithAccess(t, store, serverID, noRole, viewAndSend, []string{}, t1)
	joinWithAccess(t, store, serverID, noView, sendMessages, []string{roleMod}, t1)
	joinWithAccess(t, store, serverID, gone, viewAndSend, []string{roleMod}, t1)
	_, err := store.ApplyMembership(context.Background(), membership(serverID, gone, domain.MembershipLeft), t2)
	require.NoError(t, err)

	_, roleMembers, err := store.MentionTargets(context.Background(), serverID, nil, []string{roleMod})

	require.NoError(t, err)
	assert.ElementsMatch(t, []string{withRole, withBoth}, roleMembers,
		"only active members with the role and VIEW_CHANNEL: the others would not see the message")
}

func TestProjection_MentionTargets_SeveralRolesDoNotRepeatTheMember(t *testing.T) {
	store := projectionForTest(t)
	serverID, user := uuid.NewString(), uuid.NewString()
	joinWithAccess(t, store, serverID, user, viewAndSend, []string{roleMod, roleOther}, t1)

	_, roleMembers, err := store.MentionTargets(context.Background(), serverID, nil, []string{roleMod, roleOther})

	require.NoError(t, err)
	assert.Equal(t, []string{user}, roleMembers, "a member with both mentioned roles is notified once")
}

func TestProjection_MentionTargets_RoleNobodyHasIsEmpty(t *testing.T) {
	store := projectionForTest(t)
	serverID := uuid.NewString()
	joinWithAccess(t, store, serverID, uuid.NewString(), viewAndSend, []string{roleOther}, t1)

	_, roleMembers, err := store.MentionTargets(context.Background(), serverID, nil, []string{roleMod})

	require.NoError(t, err)
	assert.Empty(t, roleMembers)
	assert.NotNil(t, roleMembers, "an empty list and not nil, so the event carries [] and not null")
}

func TestProjection_MentionTargets_UsersAndRolesInOneCall(t *testing.T) {
	store := projectionForTest(t)
	serverID := uuid.NewString()
	direct, viaRole := uuid.NewString(), uuid.NewString()
	joinWithAccess(t, store, serverID, direct, viewAndSend, nil, t1)
	joinWithAccess(t, store, serverID, viaRole, viewAndSend, []string{roleMod}, t1)

	visible, roleMembers, err := store.MentionTargets(context.Background(), serverID, []string{direct}, []string{roleMod})

	require.NoError(t, err)
	assert.Equal(t, map[string]bool{direct: true}, visible)
	assert.Equal(t, []string{viaRole}, roleMembers)
}

func TestProjection_MentionTargets_NothingToResolveDoesNotFail(t *testing.T) {
	store := projectionForTest(t)

	visible, roleMembers, err := store.MentionTargets(context.Background(), uuid.NewString(), nil, nil)

	require.NoError(t, err)
	assert.Empty(t, visible)
	assert.Empty(t, roleMembers)
}

func TestProjection_MentionTargets_DeletedServerHasNobody(t *testing.T) {
	store := projectionForTest(t)
	serverID, user := uuid.NewString(), uuid.NewString()
	joinWithAccess(t, store, serverID, user, viewAndSend, []string{roleMod}, t1)
	_, err := store.ApplyServerDeleted(context.Background(), serverID, t2)
	require.NoError(t, err)

	visible, roleMembers, err := store.MentionTargets(context.Background(), serverID, []string{user}, []string{roleMod})

	require.NoError(t, err)
	assert.Empty(t, visible)
	assert.Empty(t, roleMembers)
}
