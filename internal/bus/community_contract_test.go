package bus_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// testdata/community-events.json son envelopes que publicó community,
// capturados del broker tal cual salieron: crear un servidor, sumar un
// miembro por invitación, crear, renombrar y borrar un canal, y que el
// miembro abandone el servidor. Todos llevan X-Correlation-Id, como llegan
// por el gateway. Si community cambia la forma de sus eventos, se vuelven a
// capturar y este test dice si chat los sigue entendiendo.
func TestCommunityContract_CapturedEvents_AreAppliedByTheProjection(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "community-events.json"))
	require.NoError(t, err)
	var bodies []json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &bodies))

	memBus := pubsubtest.New()
	proj := subscribedProjection(t, memBus)

	for _, body := range bodies {
		// Lo mismo que hace pubsub con cada mensaje que saca de la cola:
		// un envelope que no pasa Validate va a la DLQ sin llegar al handler.
		var event pubsub.Envelope
		require.NoError(t, json.Unmarshal(body, &event), "%s", body)
		require.NoError(t, event.Validate(), "%s", body)
		require.NoError(t, memBus.Publish(context.Background(), event))
	}

	const (
		server   = "771293de-63de-42c3-afd1-35451f933e26"
		owner    = "0f0f0f0f-0000-4000-8000-00000000000a"
		member   = "0f0f0f0f-0000-4000-8000-00000000000b"
		anuncios = "3a07e052-a0e7-47c1-a8d7-fadc47b430ce"
	)
	assert.Empty(t, memBus.DeadLettered())
	assert.Equal(t, []domain.Channel{
		{ID: "7ce836ac-37dc-4530-9de0-7e2754def03c", ServerID: server, Name: "general", Type: "text"},
		{ID: "d299d105-3877-4ca8-b45d-bdb255c18adb", ServerID: server, Name: "voz-general", Type: "voice"},
		{ID: anuncios, ServerID: server, Name: "anuncios", Type: "text"},
	}, proj.channels)
	assert.Equal(t, []string{anuncios}, proj.deleted)
	assert.Equal(t, []domain.Membership{
		{ServerID: server, UserID: owner, Status: domain.MembershipActive},
		{ServerID: server, UserID: member, Status: domain.MembershipActive},
		{ServerID: server, UserID: member, Status: domain.MembershipLeft},
	}, proj.memberships)
	assert.Equal(t, 7, proj.calls(), "server.created y channel.updated no se consumen")

	// community manda occurredAt con microsegundos; la proyección ordena
	// con ese valor, no con el truncado a segundos.
	assert.True(t, time.Date(2026, 9, 22, 4, 26, 28, 49675000, time.UTC).Equal(proj.occurred[0]), "occurredAt del member.joined del dueño: %s", proj.occurred[0])
}
