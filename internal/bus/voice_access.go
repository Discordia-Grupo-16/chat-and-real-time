package bus

import (
	"context"
	"errors"
	"log/slog"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/voice"
)

// EventUserSuspended lo publica identity al suspender una cuenta
// (discordia-docs/arquitectura/eventos.md).
const EventUserSuspended = "identity.user.suspended"

// errNotImplemented es provisorio, hasta que se implemente el consumidor.
var errNotImplemented = errors.New("bus: not implemented")

// VoiceAccessQueue nombra la cola COMPARTIDA que corta las llamadas de voz de
// quien pierde el acceso: sacar a alguien de una sala de LiveKit es una sola
// llamada, así que la hace una sola instancia. Con SERVICE_NAME=chat es
// chat.voice-access.
func VoiceAccessQueue(serviceName string) string {
	return serviceName + ".voice-access"
}

// MemberLeft es el data de community.member.left con el motivo de la baja.
type MemberLeft struct {
	ServerID string `json:"serverId"`
	UserID   string `json:"userId"`
	// Reason es "left", "kicked" o "banned". Puede faltar; ausente o
	// desconocido vale "left".
	Reason *string `json:"reason,omitempty"`
}

// UserSuspended es el data de identity.user.suspended.
type UserSuspended struct {
	UserID      string `json:"userId"`
	SuspendedBy string `json:"suspendedBy"`
}

// MemberAccessCutter corta la llamada de un miembro puntual.
type MemberAccessCutter interface {
	OnMemberLeft(ctx context.Context, e voice.MemberLeft) error
	OnUserSuspended(ctx context.Context, e voice.UserSuspended) error
}

// ChannelAccessCutter corta a todos los participantes de un canal.
type ChannelAccessCutter interface {
	OnChannelDeleted(ctx context.Context, channelID string) error
}

// VoiceAccessCutter es lo que necesita el consumidor de chat.voice-access.
// *voice.Service lo implementa.
type VoiceAccessCutter interface {
	MemberAccessCutter
	ChannelAccessCutter
}

// SubscribeVoiceAccess registra el consumidor de cortes de voz sobre la cola
// compartida queue (ver VoiceAccessQueue). No bloquea.
func SubscribeVoiceAccess(_ context.Context, _ pubsub.Bus, _ string, _ VoiceAccessCutter, _ *slog.Logger) error {
	return errNotImplemented
}
