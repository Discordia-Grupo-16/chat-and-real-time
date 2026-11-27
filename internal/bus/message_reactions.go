package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// EventMessageReactionsUpdated lo publica chat cuando cambian las reacciones
// de un mensaje (SCRUM-49). Catálogo: discordia-docs/arquitectura/eventos.md,
// nota 15.
const EventMessageReactionsUpdated = "chat.message.reactions-updated"

// MessageReactionsUpdated es el `data` de chat.message.reactions-updated. Lleva
// todas las reacciones del mensaje después del cambio, no el cambio: así el
// consumidor no necesita el estado anterior. Coincide campo a campo con el
// catálogo de eventos y con MessageReactionsFrame.
type MessageReactionsUpdated struct {
	MessageID        string              `json:"messageId"`
	ChannelID        string              `json:"channelId"`
	ServerID         string              `json:"serverId"`
	Reactions        []realtime.Reaction `json:"reactions"`
	ReactionsVersion int64               `json:"reactionsVersion"`
}

// SubscribeMessageReactions registra el consumer de
// chat.message.reactions-updated de esta instancia y no bloquea.
//
// Usa una cola POR INSTANCIA, como chat.message.updated y por la misma razón:
// la reacción la atiende una instancia, pero los clientes que miran el canal
// están repartidos entre todas. Con una cola compartida el cambio le llegaría a
// una sola, y en local, con una instancia, andaría perfecto.
//
// No toca ninguna base. Un duplicado o un evento fuera de orden no corrompe
// nada: el cliente aplica el frame solo si su reactionsVersion es mayor.
func SubscribeMessageReactions(ctx context.Context, bus pubsub.Bus, out Broadcaster, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue:       pubsub.PerInstanceQueue(),
		BindingKeys: []string{EventMessageReactionsUpdated},
	}
	if err := bus.Subscribe(ctx, spec, messageReactionsHandler(out, logger)); err != nil {
		return fmt.Errorf("subscribe to %s: %w", EventMessageReactionsUpdated, err)
	}
	return nil
}

func messageReactionsHandler(out Broadcaster, logger *slog.Logger) pubsub.Handler {
	return func(_ context.Context, event pubsub.Envelope) error {
		var data MessageReactionsUpdated
		if err := event.UnmarshalData(&data); err != nil {
			// Un payload que no parsea no se arregla reintentando.
			return pubsub.Permanent(err)
		}
		if data.MessageID == "" || data.ChannelID == "" || data.ServerID == "" {
			return pubsub.Permanent(fmt.Errorf("event %s has no messageId, channelId or serverId", event.EventID))
		}
		if data.ReactionsVersion < 1 {
			// Sin versión el cliente no podría ordenar el cambio, y todo cambio
			// publicado la subió al menos a 1.
			return pubsub.Permanent(fmt.Errorf("event %s has no reactionsVersion", event.EventID))
		}

		reactions := data.Reactions
		if reactions == nil {
			// Quitar la última reacción deja la lista vacía: el frame lleva []
			// y no null, que el cliente tendría que tratar aparte.
			reactions = []realtime.Reaction{}
		}
		frame, err := json.Marshal(realtime.MessageReactionsFrame{
			Type:             realtime.FrameTypeMessageReactions,
			MessageID:        data.MessageID,
			ChannelID:        data.ChannelID,
			ServerID:         data.ServerID,
			Reactions:        reactions,
			ReactionsVersion: data.ReactionsVersion,
		})
		if err != nil {
			return pubsub.Permanent(fmt.Errorf("encode message.reactions frame: %w", err))
		}

		// Las conexiones se suscriben por servidor, como con message.updated:
		// cada cliente filtra por channelId.
		out.Broadcast(data.ServerID, frame)
		logger.Info("message reactions fanned out",
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
			"channelId", data.ChannelID,
			"messageId", data.MessageID,
			"reactionsVersion", data.ReactionsVersion,
		)
		return nil
	}
}
