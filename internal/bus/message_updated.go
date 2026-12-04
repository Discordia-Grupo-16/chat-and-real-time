package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// EventMessageUpdated lo publica chat cuando una edición cambió el contenido
// de un mensaje. Catálogo: discordia-docs/arquitectura/eventos.md, nota 9.
const EventMessageUpdated = "chat.message.updated"

// MessageUpdated es el `data` de chat.message.updated. Coincide campo a campo
// con el catálogo de eventos y con MessageUpdatedFrame.
type MessageUpdated struct {
	MessageID string    `json:"messageId"`
	ChannelID string    `json:"channelId"`
	ServerID  string    `json:"serverId"`
	AuthorID  string    `json:"authorId"`
	Content   string    `json:"content"`
	EditedAt  time.Time `json:"editedAt"`
	// Mentions son las menciones recalculadas con el contenido nuevo
	// (SCRUM-47). Editar no avisa: no hay MentionedUserIDs.
	Mentions realtime.Mentions `json:"mentions"`
}

// SubscribeMessageUpdated registra el consumer de chat.message.updated de esta
// instancia y no bloquea.
//
// Usa una cola POR INSTANCIA, igual que chat.message.sent y por la misma
// razón: la edición la atiende una instancia, pero los clientes que miran el
// canal están repartidos entre todas. Con una cola compartida el cambio le
// llegaría a una sola y en local (una instancia) andaría perfecto.
//
// No toca ninguna base. Un duplicado o un evento fuera de orden no corrompe
// nada: el cliente aplica una edición solo si su editedAt es más nuevo.
func SubscribeMessageUpdated(ctx context.Context, bus pubsub.Bus, out Broadcaster, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue:       pubsub.PerInstanceQueue(),
		BindingKeys: []string{EventMessageUpdated},
	}
	if err := bus.Subscribe(ctx, spec, messageUpdatedHandler(out, logger)); err != nil {
		return fmt.Errorf("subscribe to %s: %w", EventMessageUpdated, err)
	}
	return nil
}

func messageUpdatedHandler(out Broadcaster, logger *slog.Logger) pubsub.Handler {
	return func(_ context.Context, event pubsub.Envelope) error {
		var msg MessageUpdated
		if err := event.UnmarshalData(&msg); err != nil {
			// Un payload que no parsea no se arregla reintentando.
			return pubsub.Permanent(err)
		}
		if msg.MessageID == "" || msg.ChannelID == "" || msg.ServerID == "" {
			return pubsub.Permanent(fmt.Errorf("event %s has no messageId, channelId or serverId", event.EventID))
		}
		if msg.EditedAt.IsZero() {
			// Sin editedAt el cliente no podría ordenar la edición.
			return pubsub.Permanent(fmt.Errorf("event %s has no editedAt", event.EventID))
		}

		frame, err := json.Marshal(realtime.MessageUpdatedFrame{
			Type:      realtime.FrameTypeMessageUpdated,
			MessageID: msg.MessageID,
			ChannelID: msg.ChannelID,
			ServerID:  msg.ServerID,
			AuthorID:  msg.AuthorID,
			Content:   msg.Content,
			EditedAt:  msg.EditedAt,
			Mentions:  normalizedMentions(msg.Mentions),
		})
		if err != nil {
			return pubsub.Permanent(fmt.Errorf("encode message.updated frame: %w", err))
		}

		// Las conexiones se suscriben por servidor, como con message.created:
		// cada cliente filtra por channelId.
		out.Broadcast(msg.ServerID, frame)
		logger.Info("message update fanned out",
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
			"channelId", msg.ChannelID,
			"messageId", msg.MessageID,
		)
		return nil
	}
}
