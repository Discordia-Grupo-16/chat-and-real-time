package bus_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

func reportsNotice(userID string) notice {
	return notice{userID: userID, frame: realtime.InvalidateFrame{
		Type: realtime.FrameTypeInvalidate, ServerID: serverID, Resources: []string{realtime.ResourceReports},
	}}
}

func reportCreatedEvent() bus.ReportCreated {
	channelID := uuid.NewString()
	return bus.ReportCreated{
		ReportID: uuid.NewString(), ServerID: serverID, ReporterID: uiMemberID,
		TargetType: bus.ReportTargetMessage, TargetID: uuid.NewString(), ChannelID: &channelID,
	}
}

func TestReportCreatedNotifiesOnlyModerators(t *testing.T) {
	servers := &serversStub{moderators: []string{uiOwnerID, userID}, members: []string{uiOwnerID, userID, uiMemberID}}

	rec, memBus := publishUI(t, servers, uiEvent(t, bus.EventReportCreated, reportCreatedEvent()))

	assert.ElementsMatch(t, []notice{reportsNotice(uiOwnerID), reportsNotice(userID)}, rec.snapshot())
	assert.Empty(t, memBus.DeadLettered())
}

func TestReportReviewedNotifiesModerators(t *testing.T) {
	servers := &serversStub{moderators: []string{uiOwnerID}}

	rec, _ := publishUI(t, servers, uiEvent(t, bus.EventReportReviewed, map[string]any{
		"serverId": serverID, "targetType": "user", "targetId": uiMemberID, "reviewedCount": 2,
	}))

	assert.Equal(t, []notice{reportsNotice(uiOwnerID)}, rec.snapshot())
}

func TestReportedModeratorAlsoNotified(t *testing.T) {
	servers := &serversStub{moderators: []string{uiOwnerID}}
	event := reportCreatedEvent()
	event.TargetType = bus.ReportTargetUser
	event.TargetID = uiOwnerID
	event.ChannelID = nil

	rec, _ := publishUI(t, servers, uiEvent(t, bus.EventReportCreated, event))

	assert.Equal(t, []notice{reportsNotice(uiOwnerID)}, rec.snapshot())
}

func TestPlainMembersGetNoReportNotice(t *testing.T) {
	servers := &serversStub{members: []string{uiOwnerID, uiMemberID}}

	rec, _ := publishUI(t, servers, uiEvent(t, bus.EventReportCreated, reportCreatedEvent()))

	for _, n := range rec.snapshot() {
		assert.NotEmpty(t, n.userID, "a report notice never goes to the whole server")
		assert.NotEqual(t, uiMemberID, n.userID)
	}
}

func TestReportNoticeWithABrokenServerIDIsDropped(t *testing.T) {
	servers := &serversStub{moderators: []string{uiOwnerID}}
	event := reportCreatedEvent()
	event.ServerID = "no-es-un-uuid"

	rec, memBus := publishUI(t, servers, uiEvent(t, bus.EventReportCreated, event))

	assert.Empty(t, rec.snapshot())
	require.Len(t, memBus.DeadLettered(), 1)
}
