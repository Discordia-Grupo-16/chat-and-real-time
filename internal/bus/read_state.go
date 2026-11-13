package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// EventReadStateUpdated lo publica chat cuando un PUT de lectura cambió algo.
// Catálogo: discordia-docs/arquitectura/eventos.md, nota 8.
const EventReadStateUpdated = "chat.read-state.updated"

// ReadStateUpdated es el `data` de chat.read-state.updated: hasta dónde leyó
// un usuario, con un elemento por canal que avanzó.
type ReadStateUpdated struct {
	UserID string                    `json:"userId"`
	States []realtime.ReadStateEntry `json:"states"`
}

// SubscribeReadStates registra el consumer que entrega chat.read-state.updated
// a las conexiones del usuario en esta instancia. No bloquea.
//
// Usa una cola POR INSTANCIA: SendToUser solo llega a los sockets locales, y
// la otra sesión del usuario puede estar en otra réplica. Con una cola
// compartida el aviso le llegaría a una sola y, en local (una instancia),
// andaría perfecto.
//
// No toca ninguna base. Un duplicado o un evento fuera de orden no corrompe
// nada: el cliente aplica un estado solo si avanza, con la misma tupla que el
// servidor (domain.ReadState.Advances).
func SubscribeReadStates(ctx context.Context, bus pubsub.Bus, out UserSender, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue:       pubsub.PerInstanceQueue(),
		BindingKeys: []string{EventReadStateUpdated},
	}
	if err := bus.Subscribe(ctx, spec, readStatesHandler(out, logger)); err != nil {
		return fmt.Errorf("subscribe to %s: %w", EventReadStateUpdated, err)
	}
	return nil
}

func readStatesHandler(out UserSender, logger *slog.Logger) pubsub.Handler {
	return func(_ context.Context, event pubsub.Envelope) error {
		frame, err := readStateFrame(event)
		if err != nil {
			return err
		}
		payload, err := json.Marshal(frame)
		if err != nil {
			return pubsub.Permanent(fmt.Errorf("encode read-state.updated frame: %w", err))
		}

		// No tener conexiones del usuario es lo normal en N-1 instancias: no
		// es un error y reintentar no cambiaría nada.
		out.SendToUser(frame.UserID, payload)
		logger.Debug("read state relayed",
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
			"states", len(frame.States),
		)
		return nil
	}
}

// readStateFrame traduce el evento al frame que ve el cliente. Lo que no se
// puede entregar es permanente: un payload roto no se arregla reintentando.
func readStateFrame(event pubsub.Envelope) (realtime.ReadStateUpdatedFrame, error) {
	var data ReadStateUpdated
	if err := event.UnmarshalData(&data); err != nil {
		return realtime.ReadStateUpdatedFrame{}, pubsub.Permanent(err)
	}
	userID, err := canonicalID(event, "userId", data.UserID)
	if err != nil {
		return realtime.ReadStateUpdatedFrame{}, err
	}
	if len(data.States) == 0 {
		return realtime.ReadStateUpdatedFrame{}, pubsub.Permanent(fmt.Errorf("event %s has no states", event.EventID))
	}
	for _, s := range data.States {
		for field, value := range map[string]string{
			"channelId":         s.ChannelID,
			"serverId":          s.ServerID,
			"lastReadMessageId": s.LastReadMessageID,
		} {
			if _, err := canonicalID(event, field, value); err != nil {
				return realtime.ReadStateUpdatedFrame{}, err
			}
		}
	}
	return realtime.ReadStateUpdatedFrame{
		Type:   realtime.FrameTypeReadStateUpdated,
		UserID: userID,
		States: data.States,
	}, nil
}
