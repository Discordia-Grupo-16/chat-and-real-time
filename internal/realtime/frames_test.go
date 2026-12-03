package realtime_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// El cliente decide qué hacer por la presencia de los campos, así que un
// serverId o un userId vacío no puede viajar como "" (ADR-0017).
func TestInvalidateFrame_OmitsOptionalFieldsWhenEmpty(t *testing.T) {
	raw, err := json.Marshal(realtime.InvalidateFrame{
		Type:      realtime.FrameTypeInvalidate,
		Resources: []string{realtime.ResourceServers},
	})

	require.NoError(t, err)
	assert.JSONEq(t, `{"type":"invalidate","resources":["servers"]}`, string(raw))
}

func TestInvalidateFrame_CarriesServerAndUserWhenSet(t *testing.T) {
	raw, err := json.Marshal(realtime.InvalidateFrame{
		Type:      realtime.FrameTypeInvalidate,
		ServerID:  "0f4e0000-0000-4000-8000-000000000001",
		Resources: []string{realtime.ResourceMembers},
		UserID:    "a1b20000-0000-4000-8000-000000000002",
	})

	require.NoError(t, err)
	assert.JSONEq(t,
		`{"type":"invalidate","serverId":"0f4e0000-0000-4000-8000-000000000001","resources":["members"],"userId":"a1b20000-0000-4000-8000-000000000002"}`,
		string(raw))
}

// Los nombres viajan tal cual al cliente, que filtra por ellos: renombrar uno
// sin tocar el cliente deja de avisarle.
func TestInvalidateFrame_ResourceNames_MatchTheContract(t *testing.T) {
	assert.Equal(t,
		[]string{"servers", "server", "channels", "permissions", "members", "bans", "profile", "ownershipTransfers"},
		[]string{
			realtime.ResourceServers, realtime.ResourceServer, realtime.ResourceChannels,
			realtime.ResourcePermissions, realtime.ResourceMembers, realtime.ResourceBans,
			realtime.ResourceProfile, realtime.ResourceOwnershipTransfers,
		},
		"los nombres son parte del contrato con el cliente (openapi.yaml, ADR-0017)")
}

// Es lo que lee el cliente: un nombre de campo distinto deja de actualizar el
// indicador de no leídos sin ningún error.
func TestReadStateUpdatedFrame_MatchesTheContract(t *testing.T) {
	raw, err := json.Marshal(realtime.ReadStateUpdatedFrame{
		Type:   realtime.FrameTypeReadStateUpdated,
		UserID: "a1b20000-0000-4000-8000-000000000002",
		States: []realtime.ReadStateEntry{{
			ChannelID:         "c0000000-0000-4000-8000-000000000003",
			ServerID:          "0f4e0000-0000-4000-8000-000000000001",
			LastReadMessageID: "11110000-0000-4000-8000-000000000004",
			LastReadAt:        time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC),
		}},
	})

	require.NoError(t, err)
	assert.JSONEq(t, `{
		"type": "read-state.updated",
		"userId": "a1b20000-0000-4000-8000-000000000002",
		"states": [{
			"channelId": "c0000000-0000-4000-8000-000000000003",
			"serverId": "0f4e0000-0000-4000-8000-000000000001",
			"lastReadMessageId": "11110000-0000-4000-8000-000000000004",
			"lastReadAt": "2026-11-05T12:00:00Z"
		}]
	}`, string(raw))
}

// Es lo que lee el cliente: un nombre de campo distinto deja de actualizar el
// mensaje editado sin ningún error.
func TestMessageUpdatedFrame_MatchesTheContract(t *testing.T) {
	raw, err := json.Marshal(realtime.MessageUpdatedFrame{
		Type:      realtime.FrameTypeMessageUpdated,
		MessageID: "m0000000-0000-4000-8000-000000000001",
		ChannelID: "c0000000-0000-4000-8000-000000000003",
		ServerID:  "50000000-0000-4000-8000-000000000004",
		AuthorID:  "a1b20000-0000-4000-8000-000000000002",
		Content:   "corregido",
		EditedAt:  time.Date(2026, 11, 9, 15, 30, 0, 123_000_000, time.UTC),
		Mentions:  realtime.Mentions{UserIDs: []string{"b1000000-0000-4000-8000-000000000005"}, RoleIDs: []string{}, Everyone: true},
	})

	require.NoError(t, err)
	assert.JSONEq(t, `{
		"type": "message.updated",
		"messageId": "m0000000-0000-4000-8000-000000000001",
		"channelId": "c0000000-0000-4000-8000-000000000003",
		"serverId": "50000000-0000-4000-8000-000000000004",
		"authorId": "a1b20000-0000-4000-8000-000000000002",
		"content": "corregido",
		"editedAt": "2026-11-09T15:30:00.123Z",
		"mentions": {"userIds": ["b1000000-0000-4000-8000-000000000005"], "roleIds": [], "everyone": true}
	}`, string(raw))
}

// Es lo que lee el cliente para resaltar el mensaje (SCRUM-47). Los nombres de
// campo del contrato son userIds, roleIds y everyone.
func TestMessageCreatedFrame_CarriesTheMentions(t *testing.T) {
	raw, err := json.Marshal(realtime.MessageCreatedFrame{
		Type:      realtime.FrameTypeMessageCreated,
		MessageID: "m0000000-0000-4000-8000-000000000001",
		Mentions:  realtime.Mentions{UserIDs: []string{"b1"}, RoleIDs: []string{"r1"}},
	})

	require.NoError(t, err)
	assert.Contains(t, string(raw), `"mentions":{"userIds":["b1"],"roleIds":["r1"],"everyone":false}`)
}

// Es lo que lee el cliente como "notificación destacada" (SCRUM-47). No lleva
// el contenido: el mensaje ya llegó por message.created.
func TestMentionFrame_MatchesTheContract(t *testing.T) {
	raw, err := json.Marshal(realtime.MentionFrame{
		Type:      realtime.FrameTypeMention,
		MessageID: "m0000000-0000-4000-8000-000000000001",
		ChannelID: "c0000000-0000-4000-8000-000000000003",
		ServerID:  "50000000-0000-4000-8000-000000000004",
		AuthorID:  "a1b20000-0000-4000-8000-000000000002",
		CreatedAt: time.Date(2026, 11, 9, 15, 30, 0, 123_000_000, time.UTC),
	})

	require.NoError(t, err)
	assert.JSONEq(t, `{
		"type": "mention",
		"messageId": "m0000000-0000-4000-8000-000000000001",
		"channelId": "c0000000-0000-4000-8000-000000000003",
		"serverId": "50000000-0000-4000-8000-000000000004",
		"authorId": "a1b20000-0000-4000-8000-000000000002",
		"createdAt": "2026-11-09T15:30:00.123Z"
	}`, string(raw))
}

// Es lo que lee el cliente, y no lleva contenido: el texto de un mensaje borrado
// no vuelve a salir de chat.
func TestMessageDeletedFrame_MatchesTheContract(t *testing.T) {
	raw, err := json.Marshal(realtime.MessageDeletedFrame{
		Type:      realtime.FrameTypeMessageDeleted,
		MessageID: "m0000000-0000-4000-8000-000000000001",
		ChannelID: "c0000000-0000-4000-8000-000000000003",
		ServerID:  "50000000-0000-4000-8000-000000000004",
		DeletedAt: time.Date(2026, 11, 10, 15, 30, 0, 123_000_000, time.UTC),
	})

	require.NoError(t, err)
	assert.JSONEq(t, `{
		"type": "message.deleted",
		"messageId": "m0000000-0000-4000-8000-000000000001",
		"channelId": "c0000000-0000-4000-8000-000000000003",
		"serverId": "50000000-0000-4000-8000-000000000004",
		"deletedAt": "2026-11-10T15:30:00.123Z"
	}`, string(raw))
}

// Es lo que lee el cliente: un nombre de campo distinto deja de aplicar el
// ajuste sin ningún error. El userId no viaja: el hub lo usa para elegir a quién
// se lo manda.
func TestNotificationSettingsUpdatedFrame_MatchesTheContract(t *testing.T) {
	level := "none"
	raw, err := json.Marshal(realtime.NotificationSettingsUpdatedFrame{
		Type:   realtime.FrameTypeNotificationSettingsUpdated,
		UserID: "a1b20000-0000-4000-8000-000000000002",
		Setting: realtime.NotificationSettingEntry{
			ScopeType: "channel",
			ScopeID:   "c0000000-0000-4000-8000-000000000003",
			ServerID:  "0f4e0000-0000-4000-8000-000000000001",
			Level:     &level,
			Muted:     true,
			UpdatedAt: time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC),
		},
	})

	require.NoError(t, err)
	assert.JSONEq(t, `{
		"type": "notification-settings.updated",
		"setting": {
			"scopeType": "channel",
			"scopeId": "c0000000-0000-4000-8000-000000000003",
			"serverId": "0f4e0000-0000-4000-8000-000000000001",
			"level": "none",
			"muted": true,
			"updatedAt": "2026-11-25T12:00:00Z"
		}
	}`, string(raw))
}
