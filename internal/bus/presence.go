package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/presence"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// EventPresenceChanged lo publica chat cuando cambia el estado derivado de un
// usuario (SCRUM-27). Catálogo: discordia-docs/arquitectura/eventos.md, nota 14.
const EventPresenceChanged = "chat.presence.changed"

// PresenceChanged es el `data` de chat.presence.changed.
type PresenceChanged struct {
	UserID    string          `json:"userId"`
	Status    presence.Status `json:"status"`
	UpdatedAt time.Time       `json:"updatedAt"`
}

// PublishPresenceChanged publica chat.presence.changed. El estado ya tiene que
// estar guardado.
func (p *Publisher) PublishPresenceChanged(ctx context.Context, userID string, status presence.Status, updatedAt time.Time) error {
	event, err := pubsub.NewEnvelope(EventPresenceChanged, Producer,
		PresenceChanged{UserID: userID, Status: status, UpdatedAt: updatedAt},
		pubsub.WithOccurredAt(updatedAt))
	if err != nil {
		return fmt.Errorf("build %s: %w", EventPresenceChanged, err)
	}
	if err := p.bus.Publish(ctx, event); err != nil {
		return fmt.Errorf("publish %s: %w", EventPresenceChanged, err)
	}
	return nil
}

// MemberServersReader da los servidores donde un usuario es miembro activo.
// *repository.ProjectionStore lo implementa.
type MemberServersReader interface {
	MemberServers(ctx context.Context, userID string) ([]string, error)
}

// SubscribePresence registra el consumer que entrega chat.presence.changed a
// los miembros conectados a esta instancia que comparten un servidor con el
// usuario. No bloquea.
//
// Usa una cola POR INSTANCIA: el cambio lo detecta una sola, pero esos
// miembros pueden estar conectados a cualquiera.
//
// No escribe en Mongo. Un duplicado o un evento fuera de orden no corrompe
// nada: el cliente aplica un estado solo si su updatedAt es más nuevo.
func SubscribePresence(ctx context.Context, bus pubsub.Bus, out NoticeBroadcaster, servers MemberServersReader, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue:       pubsub.PerInstanceQueue(),
		BindingKeys: []string{EventPresenceChanged},
	}
	if err := bus.Subscribe(ctx, spec, presenceHandler(out, servers, logger)); err != nil {
		return fmt.Errorf("subscribe to %s: %w", EventPresenceChanged, err)
	}
	return nil
}

func presenceHandler(out NoticeBroadcaster, servers MemberServersReader, logger *slog.Logger) pubsub.Handler {
	return func(ctx context.Context, event pubsub.Envelope) error {
		var data PresenceChanged
		if err := event.UnmarshalData(&data); err != nil {
			return pubsub.Permanent(err)
		}
		userID, err := canonicalID(event, "userId", data.UserID)
		if err != nil {
			return err
		}
		if !data.Status.Valid() || data.UpdatedAt.IsZero() {
			return pubsub.Permanent(fmt.Errorf("event %s has no valid status or updatedAt", event.EventID))
		}

		serverIDs, err := servers.MemberServers(ctx, userID)
		if err != nil {
			return fmt.Errorf("read servers of the user: %w", err)
		}
		payload, err := json.Marshal(realtime.PresenceFrame{
			Type:      realtime.FrameTypePresence,
			UserID:    userID,
			Status:    string(data.Status),
			UpdatedAt: data.UpdatedAt,
		})
		if err != nil {
			return pubsub.Permanent(fmt.Errorf("encode presence frame: %w", err))
		}
		for _, serverID := range serverIDs {
			out.BroadcastNotice(serverID, payload)
		}
		logger.Debug("presence relayed",
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
			"servers", len(serverIDs),
		)
		return nil
	}
}
