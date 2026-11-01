package realtime_test

import (
	"encoding/json"
	"testing"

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
