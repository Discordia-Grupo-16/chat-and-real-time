package bus_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

func auditLogNotice(userID string) notice {
	return notice{userID: userID, frame: realtime.InvalidateFrame{
		Type: realtime.FrameTypeInvalidate, ServerID: serverID, Resources: []string{realtime.ResourceAuditLog},
	}}
}

func auditEntryRecorded(server string) map[string]any {
	return map[string]any{"serverId": server, "entryId": uuid.NewString(), "action": "ban"}
}

func TestAuditEntryRecordedNotifiesOnlyMembersWithTheBit(t *testing.T) {
	servers := &serversStub{
		auditViewers: []string{uiOwnerID, userID},
		moderators:   []string{uiMemberID},
		members:      []string{uiOwnerID, userID, uiMemberID},
	}

	rec, memBus := publishUI(t, servers, uiEvent(t, bus.EventAuditEntryRecorded, auditEntryRecorded(serverID)))

	assert.ElementsMatch(t, []notice{auditLogNotice(uiOwnerID), auditLogNotice(userID)}, rec.snapshot())
	assert.Empty(t, memBus.DeadLettered())
}

func TestAuditEntryRecordedIsSentPerUser(t *testing.T) {
	servers := &serversStub{auditViewers: []string{uiOwnerID, userID}, members: []string{uiOwnerID, userID, uiMemberID}}

	rec, _ := publishUI(t, servers, uiEvent(t, bus.EventAuditEntryRecorded, auditEntryRecorded(serverID)))

	got := rec.snapshot()
	require.Len(t, got, 2)
	for _, n := range got {
		assert.NotEmpty(t, n.userID, "an audit log notice never goes to the whole server")
		assert.Empty(t, n.serverID)
	}
}

func TestAuditEntryRecordedWithNobodyToNotifySendsNothing(t *testing.T) {
	servers := &serversStub{members: []string{uiOwnerID, uiMemberID}}

	rec, memBus := publishUI(t, servers, uiEvent(t, bus.EventAuditEntryRecorded, auditEntryRecorded(serverID)))

	assert.Empty(t, rec.snapshot())
	assert.Empty(t, memBus.DeadLettered())
}

func TestAuditEntryRecordedWithoutAServerIDIsDropped(t *testing.T) {
	servers := &serversStub{auditViewers: []string{uiOwnerID}}

	rec, memBus := publishUI(t, servers, uiEvent(t, bus.EventAuditEntryRecorded, auditEntryRecorded("no-es-un-uuid")))

	assert.Empty(t, rec.snapshot())
	require.Len(t, memBus.DeadLettered(), 1)
}

func TestAuditEntryRecordedTwiceNotifiesTwice(t *testing.T) {
	servers := &serversStub{auditViewers: []string{uiOwnerID}}
	event := uiEvent(t, bus.EventAuditEntryRecorded, auditEntryRecorded(serverID))

	rec, memBus := publishUI(t, servers, event)
	require.NoError(t, memBus.Publish(t.Context(), event))

	assert.Equal(t, []notice{auditLogNotice(uiOwnerID), auditLogNotice(uiOwnerID)}, rec.snapshot())
}
