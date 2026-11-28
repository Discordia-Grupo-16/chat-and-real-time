package bus_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

var notifAt = time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)

func levelStr(s string) *string { return &s }

func sampleChannelSetting() bus.NotificationSettingsUpdated {
	return bus.NotificationSettingsUpdated{
		UserID: userID,
		Setting: realtime.NotificationSettingEntry{
			ScopeType: "channel", ScopeID: channelID, ServerID: serverID,
			Level: levelStr("all"), Muted: true, UpdatedAt: notifAt,
		},
	}
}

func TestPublisher_PublishesNotificationSettingsUpdatedEnvelope(t *testing.T) {
	memBus := pubsubtest.New()

	require.NoError(t, bus.NewPublisher(memBus).PublishNotificationSettingsUpdated(context.Background(), sampleChannelSetting(), testCorrelationID))

	published := memBus.PublishedOf(bus.EventNotificationSettingsUpdated)
	require.Len(t, published, 1)
	assert.Equal(t, "chat.notification-settings.updated", published[0].EventType, "the name comes from the event catalogue")
	assert.Equal(t, bus.Producer, published[0].Producer)
	assert.Equal(t, testCorrelationID, published[0].CorrelationID)
	var data bus.NotificationSettingsUpdated
	require.NoError(t, json.Unmarshal(published[0].Data, &data))
	assert.Equal(t, sampleChannelSetting(), data)
}

func TestPublisher_NotificationSettingsUpdated_ReturnsTheBrokerError(t *testing.T) {
	err := bus.NewPublisher(failingBus{}).PublishNotificationSettingsUpdated(context.Background(), sampleChannelSetting(), testCorrelationID)

	assert.ErrorIs(t, err, errBrokerDown)
}

func TestSubscribeNotificationSettings_ReturnsTheBrokerError(t *testing.T) {
	err := bus.SubscribeNotificationSettings(context.Background(), failingBus{}, &userSends{}, discardLogger)

	assert.ErrorIs(t, err, errBrokerDown)
}

// Va al usuario y no al servidor: es de él solo. El frame no repite el userId,
// que el cliente ya conoce, y lleva el ajuste completo porque chat es la fuente.
func TestNotificationSettings_EventBecomesAFrameForThatUserWithTheData(t *testing.T) {
	memBus := pubsubtest.New()
	sends := &userSends{}
	require.NoError(t, bus.SubscribeNotificationSettings(context.Background(), memBus, sends, discardLogger))

	require.NoError(t, bus.NewPublisher(memBus).PublishNotificationSettingsUpdated(context.Background(), sampleChannelSetting(), testCorrelationID))

	require.Equal(t, []string{userID}, sends.users)
	assert.JSONEq(t, `{
		"type": "notification-settings.updated",
		"setting": {
			"scopeType": "channel",
			"scopeId": "`+channelID+`",
			"serverId": "`+serverID+`",
			"level": "all",
			"muted": true,
			"updatedAt": "2026-11-25T12:00:00Z"
		}
	}`, sends.raw[0])
	assert.Empty(t, memBus.DeadLettered())
}

// Un DELETE llega como un ajuste con level null y muted false, y el cliente lo
// aplica igual que cualquier otro.
func TestNotificationSettings_ADeleteArrivesAsTheDefault(t *testing.T) {
	memBus := pubsubtest.New()
	sends := &userSends{}
	require.NoError(t, bus.SubscribeNotificationSettings(context.Background(), memBus, sends, discardLogger))
	update := sampleChannelSetting()
	update.Setting.Level, update.Setting.Muted = nil, false

	require.NoError(t, bus.NewPublisher(memBus).PublishNotificationSettingsUpdated(context.Background(), update, testCorrelationID))

	require.Len(t, sends.raw, 1)
	assert.Contains(t, sends.raw[0], `"level":null`, "an inheriting level must be written as null, not omitted")
	assert.Contains(t, sends.raw[0], `"muted":false`)
}

func TestNotificationSettings_AServerSettingCarriesItsOwnID(t *testing.T) {
	memBus := pubsubtest.New()
	sends := &userSends{}
	require.NoError(t, bus.SubscribeNotificationSettings(context.Background(), memBus, sends, discardLogger))
	update := sampleChannelSetting()
	update.Setting.ScopeType, update.Setting.ScopeID = "server", serverID

	require.NoError(t, bus.NewPublisher(memBus).PublishNotificationSettingsUpdated(context.Background(), update, testCorrelationID))

	assert.Len(t, sends.raw, 1)
	assert.Empty(t, memBus.DeadLettered())
}

func TestNotificationSettings_IdsLeaveInCanonicalForm(t *testing.T) {
	memBus := pubsubtest.New()
	sends := &userSends{}
	require.NoError(t, bus.SubscribeNotificationSettings(context.Background(), memBus, sends, discardLogger))
	update := sampleChannelSetting()
	update.UserID = "7E0C4B1A-2F3D-4E5F-8A9B-0C1D2E3F4A5B"
	update.Setting.ScopeID = "6F1C1F0E-0C3A-4D43-9A55-3F5D3C6F9A01"

	require.NoError(t, bus.NewPublisher(memBus).PublishNotificationSettingsUpdated(context.Background(), update, testCorrelationID))

	require.Equal(t, []string{userID}, sends.users, "the user must be found by its canonical id")
	assert.Contains(t, sends.raw[0], `"scopeId":"`+channelID+`"`)
}

func TestNotificationSettings_InvalidPayload_IsDroppedWithoutRetriesAndSendsNothing(t *testing.T) {
	change := func(f func(*bus.NotificationSettingsUpdated)) bus.NotificationSettingsUpdated {
		u := sampleChannelSetting()
		f(&u)
		return u
	}
	cases := map[string]any{
		"setting no es un objeto": map[string]any{"userId": userID, "setting": "texto"},
		"sin userId":              change(func(u *bus.NotificationSettingsUpdated) { u.UserID = "" }),
		"userId no es uuid":       change(func(u *bus.NotificationSettingsUpdated) { u.UserID = "no-es-uuid" }),
		"sin scopeId":             change(func(u *bus.NotificationSettingsUpdated) { u.Setting.ScopeID = "" }),
		"sin serverId":            change(func(u *bus.NotificationSettingsUpdated) { u.Setting.ServerID = "" }),
		"scopeType desconocido":   change(func(u *bus.NotificationSettingsUpdated) { u.Setting.ScopeType = "role" }),
		"sin scopeType":           change(func(u *bus.NotificationSettingsUpdated) { u.Setting.ScopeType = "" }),
		"level desconocido":       change(func(u *bus.NotificationSettingsUpdated) { u.Setting.Level = levelStr("loud") }),
		"sin updatedAt":           change(func(u *bus.NotificationSettingsUpdated) { u.Setting.UpdatedAt = time.Time{} }),
		"servidor con otro id": change(func(u *bus.NotificationSettingsUpdated) {
			u.Setting.ScopeType = "server" // scopeId es el del canal, serverId el del servidor
		}),
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			memBus := pubsubtest.New()
			memBus.MaxRetries = 3
			sends := &userSends{}
			require.NoError(t, bus.SubscribeNotificationSettings(context.Background(), memBus, sends, discardLogger))
			event, err := pubsub.NewEnvelope(bus.EventNotificationSettingsUpdated, bus.Producer, data)
			require.NoError(t, err)

			require.NoError(t, memBus.Publish(context.Background(), event))

			assert.Empty(t, sends.raw, "an invalid event reaches nobody")
			assert.Len(t, memBus.DeadLettered(), 1)
		})
	}
}

// Es la cola por instancia, contra hubs de verdad: el usuario tiene un socket
// en cada instancia y cada una le entrega al suyo. Con una cola compartida solo
// uno de los dos lo recibiría, y con una sola instancia no se notaría.
func TestNotificationSettings_EveryInstanceDeliversToItsOwnConnections(t *testing.T) {
	memBus := pubsubtest.New()
	instanceA := newInstance(t, memBus)
	instanceB := newInstance(t, memBus)
	for _, inst := range []*instance{instanceA, instanceB} {
		require.NoError(t, bus.SubscribeNotificationSettings(context.Background(), memBus, inst.hub, discardLogger))
	}
	sessionA := instanceA.connectAs(t, userID)
	sessionB := instanceB.connectAs(t, userID)

	require.NoError(t, bus.NewPublisher(memBus).PublishNotificationSettingsUpdated(context.Background(), sampleChannelSetting(), testCorrelationID))

	for _, got := range []string{readText(t, sessionA), readText(t, sessionB)} {
		var frame realtime.NotificationSettingsUpdatedFrame
		require.NoError(t, json.Unmarshal([]byte(got), &frame))
		assert.Equal(t, realtime.FrameTypeNotificationSettingsUpdated, frame.Type)
		assert.Equal(t, sampleChannelSetting().Setting, frame.Setting)
	}
}
