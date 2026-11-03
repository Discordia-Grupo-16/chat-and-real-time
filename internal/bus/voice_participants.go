package bus

import (
	"context"
	"fmt"
	"time"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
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
