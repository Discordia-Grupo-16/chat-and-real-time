package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/voice"
)

// EventVoiceParticipantsChanged es el eventType (y la routing key) del cambio
// de quién está en una sala de voz (SCRUM-54). Catálogo:
// discordia-docs/arquitectura/eventos.md.
const EventVoiceParticipantsChanged = "chat.voice.participants-changed"

var _ voice.ParticipantsPublisher = (*Publisher)(nil)

// VoiceParticipantsChanged es el data de chat.voice.participants-changed. Lleva
// la lista completa y no un delta (W10, ADR-0017).
type VoiceParticipantsChanged struct {
	ServerID     string             `json:"serverId"`
	ChannelID    string             `json:"channelId"`
	Participants []VoiceParticipant `json:"participants"` // nunca nil: vacío es "el canal quedó vacío"
	SyncedAt     time.Time          `json:"syncedAt"`
}

// VoiceParticipant es una entrada de VoiceParticipantsChanged.
type VoiceParticipant struct {
	UserID   string    `json:"userId"`
	JoinedAt time.Time `json:"joinedAt"`
}

// PublishVoiceParticipantsChanged publica chat.voice.participants-changed con
// la foto de room. correlationID es el del webhook que la originó.
//
// La foto tiene que estar guardada antes de llamar acá. occurredAt es el
// SyncedAt de la foto, no cuándo se publica: es lo que ordena los eventos del
// lado de los consumers.
func (p *Publisher) PublishVoiceParticipantsChanged(ctx context.Context, room domain.VoiceRoom, correlationID string) error {
	participants := make([]VoiceParticipant, 0, len(room.Participants))
	for _, participant := range room.Participants {
		participants = append(participants, VoiceParticipant{
			UserID:   participant.UserID,
			JoinedAt: participant.JoinedAt.UTC(),
		})
	}
	data := VoiceParticipantsChanged{
		ServerID:     room.ServerID,
		ChannelID:    room.ChannelID,
		Participants: participants,
		SyncedAt:     room.SyncedAt.UTC(),
	}

	var opts []pubsub.EnvelopeOption
	if correlationID != "" {
		opts = append(opts, pubsub.WithCorrelationID(correlationID))
	}
	if !room.SyncedAt.IsZero() {
		opts = append(opts, pubsub.WithOccurredAt(room.SyncedAt))
	}

	event, err := pubsub.NewEnvelope(EventVoiceParticipantsChanged, Producer, data, opts...)
	if err != nil {
		return fmt.Errorf("build %s: %w", EventVoiceParticipantsChanged, err)
	}
	if err := p.bus.Publish(ctx, event); err != nil {
		return fmt.Errorf("publish %s: %w", EventVoiceParticipantsChanged, err)
	}
	return nil
}

// SubscribeVoiceParticipantsChanged registra el consumer de
// chat.voice.participants-changed de esta instancia y no bloquea: vive hasta
// que se cancela ctx o se cierra el cliente del bus.
//
// Igual que chat.message.sent, usa una cola POR INSTANCIA (W10): el webhook
// le llega a una sola instancia, pero los clientes que miran el servidor
// están repartidos entre todas. Con una cola compartida, solo una se
// enteraría.
//
// Tampoco toca ninguna base: el evento lleva la lista completa y el cliente
// descarta un frame atrasado o repetido por su syncedAt (W13), así que un
// evento repetido o fuera de orden no rompe nada.
func SubscribeVoiceParticipantsChanged(ctx context.Context, bus pubsub.Bus, out Broadcaster, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue:       pubsub.PerInstanceQueue(),
		BindingKeys: []string{EventVoiceParticipantsChanged},
	}
	if err := bus.Subscribe(ctx, spec, voiceParticipantsChangedHandler(out, logger)); err != nil {
		return fmt.Errorf("subscribe to %s: %w", EventVoiceParticipantsChanged, err)
	}
	return nil
}

func voiceParticipantsChangedHandler(out Broadcaster, logger *slog.Logger) pubsub.Handler {
	return func(_ context.Context, event pubsub.Envelope) error {
		var changed VoiceParticipantsChanged
		if err := event.UnmarshalData(&changed); err != nil {
			// Un payload que no parsea no se arregla reintentando.
			return pubsub.Permanent(err)
		}
		if changed.ServerID == "" || changed.ChannelID == "" {
			return pubsub.Permanent(fmt.Errorf("event %s has no serverId or channelId", event.EventID))
		}
		// Una lista vacía ([]) es válida: el canal quedó vacío. Una lista que
		// falta (nil) no: transmitirla como vacía borraría a todos de la
		// pantalla de los clientes por un evento mal armado. Sin syncedAt el
		// cliente no puede ordenar el frame (W13).
		if changed.Participants == nil || changed.SyncedAt.IsZero() {
			return pubsub.Permanent(fmt.Errorf("event %s has no participants or syncedAt", event.EventID))
		}

		participants := make([]realtime.VoiceParticipant, 0, len(changed.Participants))
		for _, participant := range changed.Participants {
			participants = append(participants, realtime.VoiceParticipant{
				UserID:   participant.UserID,
				JoinedAt: participant.JoinedAt.UTC(),
			})
		}
		frame, err := json.Marshal(realtime.VoiceParticipantsUpdatedFrame{
			Type:         realtime.FrameTypeVoiceParticipantsUpdated,
			ServerID:     changed.ServerID,
			ChannelID:    changed.ChannelID,
			Participants: participants,
			SyncedAt:     changed.SyncedAt.UTC(),
		})
		if err != nil {
			return pubsub.Permanent(fmt.Errorf("encode voice-participants.updated frame: %w", err))
		}

		// Las conexiones se suscriben por servidor (W11): el frame le llega a
		// todos los miembros conectados y cada cliente filtra por channelId.
		out.Broadcast(changed.ServerID, frame)
		logger.Info("voice participants fanned out",
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
			"channelId", changed.ChannelID,
			"participants", len(participants),
		)
		return nil
	}
}
