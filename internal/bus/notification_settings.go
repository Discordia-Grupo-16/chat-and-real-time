package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// EventNotificationSettingsUpdated lo publica chat cuando un PUT o un DELETE de
// preferencias de notificación cambió algo. Catálogo:
// discordia-docs/arquitectura/eventos.md, nota 17.
const EventNotificationSettingsUpdated = "chat.notification-settings.updated"

// NotificationSettingsUpdated es el `data` de chat.notification-settings.updated:
// el ajuste que cambió, para las otras sesiones de ese usuario. Un DELETE lleva
// el ajuste con level null y muted false.
type NotificationSettingsUpdated struct {
	UserID  string                            `json:"userId"`
	Setting realtime.NotificationSettingEntry `json:"setting"`
}

// SubscribeNotificationSettings registra el consumer que entrega
// chat.notification-settings.updated a las conexiones del usuario en esta
// instancia. No bloquea.
//
// Usa una cola POR INSTANCIA, por lo mismo que SubscribeReadStates: SendToUser
// solo llega a los sockets locales, y la otra sesión del usuario puede estar en
// otra réplica. Con una cola compartida el aviso le llegaría a una sola y, en
// local (una instancia), andaría perfecto.
//
// No toca ninguna base. Un duplicado o un evento fuera de orden no corrompe
// nada: el cliente aplica un ajuste solo si su updatedAt es más nuevo que el que
// tiene para ese alcance.
func SubscribeNotificationSettings(ctx context.Context, bus pubsub.Bus, out UserSender, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue:       pubsub.PerInstanceQueue(),
		BindingKeys: []string{EventNotificationSettingsUpdated},
	}
	if err := bus.Subscribe(ctx, spec, notificationSettingsHandler(out, logger)); err != nil {
		return fmt.Errorf("subscribe to %s: %w", EventNotificationSettingsUpdated, err)
	}
	return nil
}

func notificationSettingsHandler(out UserSender, logger *slog.Logger) pubsub.Handler {
	return func(_ context.Context, event pubsub.Envelope) error {
		frame, err := notificationSettingsFrame(event)
		if err != nil {
			return err
		}
		payload, err := json.Marshal(frame)
		if err != nil {
			return pubsub.Permanent(fmt.Errorf("encode notification-settings.updated frame: %w", err))
		}

		// No tener conexiones del usuario es lo normal en N-1 instancias: no
		// es un error y reintentar no cambiaría nada.
		out.SendToUser(frame.UserID, payload)
		logger.Debug("notification setting relayed",
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
			"scopeType", frame.Setting.ScopeType,
		)
		return nil
	}
}

// notificationSettingsFrame traduce el evento al frame que ve el cliente. Lo que
// no se puede entregar es permanente: un payload roto no se arregla
// reintentando. Los ids salen en su forma canónica, que es la que el cliente
// usa para buscar el ajuste.
func notificationSettingsFrame(event pubsub.Envelope) (realtime.NotificationSettingsUpdatedFrame, error) {
	var data NotificationSettingsUpdated
	if err := event.UnmarshalData(&data); err != nil {
		return realtime.NotificationSettingsUpdatedFrame{}, pubsub.Permanent(err)
	}
	userID, err := canonicalID(event, "userId", data.UserID)
	if err != nil {
		return realtime.NotificationSettingsUpdatedFrame{}, err
	}

	setting := data.Setting
	if setting.ScopeID, err = canonicalID(event, "setting.scopeId", setting.ScopeID); err != nil {
		return realtime.NotificationSettingsUpdatedFrame{}, err
	}
	if setting.ServerID, err = canonicalID(event, "setting.serverId", setting.ServerID); err != nil {
		return realtime.NotificationSettingsUpdatedFrame{}, err
	}
	switch domain.NotificationScope(setting.ScopeType) {
	case domain.ScopeServer:
		// El ajuste de un servidor lleva su propio id como serverId (contrato).
		if setting.ScopeID != setting.ServerID {
			return realtime.NotificationSettingsUpdatedFrame{}, pubsub.Permanent(fmt.Errorf(
				"event %s: server setting with scopeId %s and serverId %s", event.EventID, setting.ScopeID, setting.ServerID))
		}
	case domain.ScopeChannel:
	default:
		return realtime.NotificationSettingsUpdatedFrame{}, pubsub.Permanent(fmt.Errorf(
			"event %s: unknown scopeType %q", event.EventID, setting.ScopeType))
	}
	if setting.Level != nil {
		if _, err := domain.ParseNotificationLevel(*setting.Level); err != nil {
			return realtime.NotificationSettingsUpdatedFrame{}, pubsub.Permanent(fmt.Errorf(
				"event %s: unknown level %q", event.EventID, *setting.Level))
		}
	}
	if setting.UpdatedAt.IsZero() {
		return realtime.NotificationSettingsUpdatedFrame{}, pubsub.Permanent(fmt.Errorf(
			"event %s: setting without updatedAt, the client could not order it", event.EventID))
	}

	return realtime.NotificationSettingsUpdatedFrame{
		Type:    realtime.FrameTypeNotificationSettingsUpdated,
		UserID:  userID,
		Setting: setting,
	}, nil
}
