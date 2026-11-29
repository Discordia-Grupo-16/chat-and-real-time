package bus_test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// --- community.member.permissions-changed con roleIds (SCRUM-47) ---

func publishMembers(t *testing.T, memBus *pubsubtest.Bus, members ...map[string]any) {
	t.Helper()
	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventPermissionsChanged, map[string]any{
		"serverId": serverID,
		"members":  members,
	})))
}

func TestCommunityProjection_PermissionsChanged_AppliesTheRoleIDsWithThePermissions(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)
	mods, writers := uuid.NewString(), uuid.NewString()

	publishMembers(t, memBus, map[string]any{
		"userId": userID, "permissions": int64(domain.PermissionViewChannel), "roleIds": []string{mods, writers},
	})

	require.Len(t, proj.permissions, 1)
	got := proj.permissions[0]
	assert.Equal(t, domain.PermissionViewChannel, got.permissions)
	require.NotNil(t, got.roleIDs)
	assert.Equal(t, []string{mods, writers}, *got.roleIDs, "roles and permissions arrive in the same call, with the same watermark")
}

func TestCommunityProjection_PermissionsChanged_RoleIDsAreStoredInCanonicalForm(t *testing.T) {
	// Las claves de la proyección se arman con ids en minúscula y se buscan con
	// los que manda el gateway: dos grafías del mismo UUID no pueden ser dos roles.
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)
	role := uuid.NewString()

	publishMembers(t, memBus, map[string]any{
		"userId": userID, "permissions": int64(1), "roleIds": []string{strings.ToUpper(role)},
	})

	require.Len(t, proj.permissions, 1)
	require.NotNil(t, proj.permissions[0].roleIDs)
	assert.Equal(t, []string{role}, *proj.permissions[0].roleIDs)
}

func TestCommunityProjection_PermissionsChanged_EmptyRoleIDsIsAMemberWithoutRoles(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	publishMembers(t, memBus, map[string]any{"userId": userID, "permissions": int64(1), "roleIds": []string{}})

	require.Len(t, proj.permissions, 1)
	require.NotNil(t, proj.permissions[0].roleIDs, "an empty list is information: the member lost every role")
	assert.Empty(t, *proj.permissions[0].roleIDs)
}

func TestCommunityProjection_PermissionsChanged_WithoutRoleIDsLeavesTheStoredOnesAlone(t *testing.T) {
	// Un evento publicado antes de SCRUM-47, o por un community que todavía no
	// manda el campo: no es "sin roles", es "no sé".
	cases := map[string]map[string]any{
		"sin el campo": {"userId": userID, "permissions": int64(1)},
		"con null":     {"userId": userID, "permissions": int64(1), "roleIds": nil},
	}
	for name, member := range cases {
		t.Run(name, func(t *testing.T) {
			memBus := pubsubtest.New()
			proj := subscribedProjection(t, memBus)

			publishMembers(t, memBus, member)

			require.Len(t, proj.permissions, 1)
			assert.Nil(t, proj.permissions[0].roleIDs)
			assert.Empty(t, memBus.DeadLettered())
		})
	}
}

func TestCommunityProjection_PermissionsChanged_EachMemberCarriesItsOwnRoles(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)
	other, role := uuid.NewString(), uuid.NewString()

	publishMembers(t, memBus,
		map[string]any{"userId": userID, "permissions": int64(1), "roleIds": []string{role}},
		map[string]any{"userId": other, "permissions": int64(1), "roleIds": []string{}},
	)

	require.Len(t, proj.permissions, 2)
	assert.Equal(t, []string{role}, *proj.permissions[0].roleIDs)
	assert.Empty(t, *proj.permissions[1].roleIDs)
}

func TestCommunityProjection_PermissionsChanged_InvalidRoleIDIsDeadLetteredWithoutApplyingTheEntry(t *testing.T) {
	memBus := pubsubtest.New()
	memBus.MaxRetries = 3
	proj := subscribedProjection(t, memBus)

	publishMembers(t, memBus, map[string]any{"userId": userID, "permissions": int64(1), "roleIds": []string{"rol-de-mentira"}})

	assert.Empty(t, proj.permissions, "an entry with a bad role id is not half applied")
	assert.Len(t, memBus.DeadLettered(), 1)
}

// Lo que community publica hoy, tal como sale de permissions.changed_event.
func TestCommunityProjection_PermissionsChanged_AcceptsTheShapeCommunityPublishes(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)
	owner, defaultRole := uuid.NewString(), uuid.NewString()

	// permissions 1023 es ALL en community antes de los bits de INF-33.
	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventPermissionsChanged, bus.PermissionsChanged{
		ServerID: serverID,
		Members:  []bus.MemberPermissions{{UserID: owner, Permissions: 1023, RoleIDs: &[]string{defaultRole}}},
	})))

	require.Len(t, proj.permissions, 1)
	assert.Equal(t, []string{defaultRole}, *proj.permissions[0].roleIDs)
	assert.Empty(t, memBus.DeadLettered())
}
