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

// EventMessageDeleted lo publica chat cuando se borra un mensaje. Catálogo:
// discordia-docs/arquitectura/eventos.md, nota 9.
const EventMessageDeleted = "chat.message.deleted"

// MessageDeleted es el `data` de chat.message.deleted. No lleva contenido: el
// texto de un mensaje borrado no vuelve a salir de chat, ni por la API ni por
// el bus.
type MessageDeleted struct {
	MessageID string    `json:"messageId"`
	ChannelID string    `json:"channelId"`
	ServerID  string    `json:"serverId"`
	DeletedAt time.Time `json:"deletedAt"`
}

// SubscribeMessageDeleted registra el consumer de chat.message.deleted de esta
// instancia y no bloquea.
//
// Usa una cola POR INSTANCIA, igual que chat.message.sent y .updated: el
// borrado lo atiende una instancia y los clientes que miran el canal están
// repartidos entre todas.
//
// No toca ninguna base. Un borrado no se deshace, así que un duplicado o un
// evento fuera de orden solo saca de la lista algo que ya no estaba.
func SubscribeMessageDeleted(ctx context.Context, bus pubsub.Bus, out Broadcaster, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue:       pubsub.PerInstanceQueue(),
		BindingKeys: []string{EventMessageDeleted},
	}
	if err := bus.Subscribe(ctx, spec, messageDeletedHandler(out, logger)); err != nil {
		return fmt.Errorf("subscribe to %s: %w", EventMessageDeleted, err)
	}
	return nil
}

func messageDeletedHandler(out Broadcaster, logger *slog.Logger) pubsub.Handler {
	return func(_ context.Context, event pubsub.Envelope) error {
		var msg MessageDeleted
		if err := event.UnmarshalData(&msg); err != nil {
			// Un payload que no parsea no se arregla reintentando.
			return pubsub.Permanent(err)
		}
		if msg.MessageID == "" || msg.ChannelID == "" || msg.ServerID == "" {
			return pubsub.Permanent(fmt.Errorf("event %s has no messageId, channelId or serverId", event.EventID))
		}

		frame, err := json.Marshal(realtime.MessageDeletedFrame{
			Type:      realtime.FrameTypeMessageDeleted,
			MessageID: msg.MessageID,
			ChannelID: msg.ChannelID,
			ServerID:  msg.ServerID,
			DeletedAt: msg.DeletedAt,
		})
		if err != nil {
			return pubsub.Permanent(fmt.Errorf("encode message.deleted frame: %w", err))
		}

		out.Broadcast(msg.ServerID, frame)
		logger.Info("message deletion fanned out",
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
			"channelId", msg.ChannelID,
			"messageId", msg.MessageID,
		)
		return nil
	}
}
