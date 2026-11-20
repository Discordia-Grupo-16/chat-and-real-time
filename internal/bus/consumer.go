package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// Broadcaster empuja un payload a las conexiones de esta instancia
// suscriptas a un servidor. *realtime.Hub lo implementa.
type Broadcaster interface {
	Broadcast(serverID string, payload []byte)
}

// UserSender empuja un payload a todas las conexiones de un usuario en esta
// instancia, sin importar a qué servidores esté suscripto. *realtime.Hub lo
// implementa.
type UserSender interface {
	SendToUser(userID string, payload []byte)
}

// SubscribeMessageSent registra el consumer de chat.message.sent de esta
// instancia y no bloquea: vive hasta que se cancela ctx o se cierra el
// cliente del bus.
//
// Usa una cola POR INSTANCIA, no compartida, a propósito. Cada instancia
// tiene conectados clientes distintos, así que cada una tiene que enterarse
// de todos los mensajes; con una cola compartida el mensaje le llegaría a
// una sola instancia y los clientes de las demás no verían nada, sin error
// ni log (discordia-docs/arquitectura/eventos.md).
//
// Ese consumer no toca ninguna base: reenviar por WebSocket es idempotente
// para el estado del servidor (el cliente deduplica por messageId) y un
// evento repetido no rompe nada, así que no necesita más idempotencia que
// esa.
func SubscribeMessageSent(ctx context.Context, bus pubsub.Bus, out Broadcaster, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue:       pubsub.PerInstanceQueue(),
		BindingKeys: []string{EventMessageSent},
	}
	if err := bus.Subscribe(ctx, spec, messageSentHandler(out, logger)); err != nil {
		return fmt.Errorf("subscribe to %s: %w", EventMessageSent, err)
	}
	return nil
}

func messageSentHandler(out Broadcaster, logger *slog.Logger) pubsub.Handler {
	return func(_ context.Context, event pubsub.Envelope) error {
		var msg MessageSent
		if err := event.UnmarshalData(&msg); err != nil {
			// Un payload que no parsea no se arregla reintentando.
			return pubsub.Permanent(err)
		}
		if msg.ChannelID == "" || msg.ServerID == "" {
			return pubsub.Permanent(fmt.Errorf("event %s has no channelId or serverId", event.EventID))
		}

		attachments := make([]realtime.AttachmentFrame, len(msg.Attachments))
		for i, a := range msg.Attachments {
			attachments[i] = realtime.AttachmentFrame{URL: a.URL, Filename: a.Filename, ContentType: a.ContentType}
		}
		frame, err := json.Marshal(realtime.MessageCreatedFrame{
			Type:            realtime.FrameTypeMessageCreated,
			MessageID:       msg.MessageID,
			ChannelID:       msg.ChannelID,
			ServerID:        msg.ServerID,
			AuthorID:        msg.AuthorID,
			Content:         msg.Content,
			CreatedAt:       msg.CreatedAt,
			ClientMessageID: msg.ClientMessageID,
			Attachments:     attachments,
		})
		if err != nil {
			return pubsub.Permanent(fmt.Errorf("encode message.created frame: %w", err))
		}

		// Las conexiones se suscriben por servidor (ver realtime.Hub): el
		// frame le llega a todos los miembros conectados del servidor y
		// cada cliente filtra por channelId.
		out.Broadcast(msg.ServerID, frame)
		// Info y no Debug: es el otro extremo de "message sent" (la
		// instancia que recibió el envío), y el correlationId en los logs de
		// las dos es lo que permite seguir un mensaje entre instancias.
		logger.Info("message fanned out",
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
			"channelId", msg.ChannelID,
		)
		return nil
	}
}
