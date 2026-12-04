package bus_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
)

// Los ajustes de notificación se borran según lo que cuentan los eventos de
// community (SCRUM-78): al dejar un servidor, y al borrarse un servidor o un
// canal. Suspender un servidor no borra nada, porque se puede reactivar.

func TestCommunityProjection_MemberLeft_ForgetsTheNotificationSettings(t *testing.T) {
	for _, reason := range []string{"left", "kicked", "banned"} {
		t.Run(reason, func(t *testing.T) {
			memBus := pubsubtest.New()
			proj := subscribedProjection(t, memBus)

			require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberLeft,
				map[string]string{"serverId": serverID, "userId": userID, "reason": reason})))

			assert.Equal(t, []memberKey{{serverID, userID}}, proj.forgottenMembers,
				"whoever leaves, however (reason %q), loses the settings they saved in that server", reason)
			assert.Empty(t, memBus.DeadLettered())
		})
	}
}

func TestCommunityProjection_MemberJoined_DoesNotForgetAnything(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberJoined,
		bus.MemberChanged{ServerID: serverID, UserID: userID})))

	assert.Empty(t, proj.forgottenMembers, "joining must never delete what the user saved")
}

// El borrado decide con la membresía guardada, no con el evento: un left viejo
// (applied=false) igual lo pide, y la proyección real no borra si el usuario
// ya volvió a entrar. Atarlo a applied perdería el borrado si falló la primera
// vez y pubsub reintenta, porque en el reintento ya no se aplica nada.
func TestCommunityProjection_StaleMemberLeft_StillAsksToForget(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)
	proj.stale = true

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberLeft,
		bus.MemberChanged{ServerID: serverID, UserID: userID})))

	assert.Equal(t, []memberKey{{serverID, userID}}, proj.forgottenMembers)
}

func TestCommunityProjection_MemberLeft_ForgetFailureIsRetried(t *testing.T) {
	memBus := pubsubtest.New()
	memBus.MaxRetries = 2
	proj := subscribedProjection(t, memBus)
	proj.forgetFailures = 1
	proj.stale = true // en el reintento ApplyMembership ya no aplicaría nada

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberLeft,
		bus.MemberChanged{ServerID: serverID, UserID: userID})))

	assert.Equal(t, []memberKey{{serverID, userID}}, proj.forgottenMembers, "the retry must delete what the first attempt could not")
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjection_MemberLeft_ForgetFailingForGoodIsDeadLettered(t *testing.T) {
	memBus := pubsubtest.New()
	memBus.MaxRetries = 2
	proj := subscribedProjection(t, memBus)
	proj.forgetFailures = 10

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventMemberLeft,
		bus.MemberChanged{ServerID: serverID, UserID: userID})))

	assert.Empty(t, proj.forgottenMembers)
	assert.Len(t, memBus.DeadLettered(), 1, "a failure to delete must not be swallowed")
}

func TestCommunityProjection_ServerDeleted_ForgetsTheNotificationSettingsOfTheServer(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventServerDeleted, bus.ServerDeleted{ServerID: serverID})))

	assert.Equal(t, []string{serverID}, proj.forgottenServers)
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjection_StaleServerDeleted_StillForgets(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)
	proj.stale = true

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventServerDeleted, bus.ServerDeleted{ServerID: serverID})))

	assert.Equal(t, []string{serverID}, proj.forgottenServers, "a deleted server does not come back: deleting twice is harmless")
}

func TestCommunityProjection_ChannelDeleted_ForgetsTheNotificationSettingsOfTheChannel(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventChannelDeleted, bus.ChannelDeleted{ChannelID: channelID})))

	assert.Equal(t, []string{channelID}, proj.forgottenChannels)
	assert.Empty(t, proj.forgottenServers, "deleting a channel must not delete the server's setting")
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjection_ServerDeleted_ForgetFailureIsRetried(t *testing.T) {
	memBus := pubsubtest.New()
	memBus.MaxRetries = 2
	proj := subscribedProjection(t, memBus)
	proj.forgetFailures = 1

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventServerDeleted, bus.ServerDeleted{ServerID: serverID})))

	assert.Equal(t, []string{serverID}, proj.forgottenServers)
	assert.Empty(t, memBus.DeadLettered())
}

func TestCommunityProjection_ServerSuspendedAndReactivated_ForgetNothing(t *testing.T) {
	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventServerSuspended, bus.ServerSuspended{ServerID: serverID})))
	require.NoError(t, memBus.Publish(context.Background(), communityEvent(t, bus.EventServerReactivated, bus.ServerReactivated{ServerID: serverID})))

	assert.Empty(t, proj.forgottenServers, "a suspended server can be reactivated: the settings must still be there")
	assert.Empty(t, proj.forgottenMembers)
	assert.Empty(t, proj.forgottenChannels)
}
