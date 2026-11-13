package bus

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/voice"
)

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

// MemberAccessCutter corta la llamada de un miembro puntual.
type MemberAccessCutter interface {
	OnMemberLeft(ctx context.Context, e voice.MemberLeft) error
	OnUserSuspended(ctx context.Context, e voice.UserSuspended) error
}

// ChannelAccessCutter corta a todos los participantes de un canal.
type ChannelAccessCutter interface {
	OnChannelDeleted(ctx context.Context, channelID string) error
}

// ServerAccessCutter corta las salas de un servidor eliminado.
type ServerAccessCutter interface {
	OnServerDeleted(ctx context.Context, serverID string) error
	OnServerSuspended(ctx context.Context, e voice.ServerSuspended) error
}

// PermissionsAccessCutter corta a los miembros que perdieron los permisos de
// voz.
type PermissionsAccessCutter interface {
	OnPermissionsChanged(ctx context.Context, e voice.PermissionsChanged) error
}

// VoiceAccessCutter es lo que necesita el consumidor de chat.voice-access.
// *voice.Service lo implementa.
type VoiceAccessCutter interface {
	MemberAccessCutter
	ChannelAccessCutter
	ServerAccessCutter
	PermissionsAccessCutter
}

// SubscribeVoiceAccess registra el consumidor de cortes de voz sobre la cola
// compartida queue (ver VoiceAccessQueue): community.member.left,
// community.channel.deleted, community.server.deleted,
// community.member.permissions-changed, community.server.suspended e
// identity.user.suspended. No bloquea.
//
// Un payload inválido va directo a la DLQ; un error del cutter (por ejemplo,
// LiveKit caído) se reintenta con el backoff de pubsub.
func SubscribeVoiceAccess(ctx context.Context, bus pubsub.Bus, queue string, cutter VoiceAccessCutter, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue:       pubsub.SharedQueue(queue),
		BindingKeys: []string{EventMemberLeft, EventChannelDeleted, EventServerDeleted, EventServerSuspended, EventPermissionsChanged, EventUserSuspended},
	}
	if err := bus.Subscribe(ctx, spec, voiceAccessHandler(cutter, logger)); err != nil {
		return fmt.Errorf("subscribe to voice access events: %w", err)
	}
	return nil
}

func voiceAccessHandler(cutter VoiceAccessCutter, logger *slog.Logger) pubsub.Handler {
	return func(ctx context.Context, event pubsub.Envelope) error {
		if err := cutVoiceAccess(ctx, cutter, event); err != nil {
			return err
		}
		logger.DebugContext(ctx, "voice access event processed",
			"eventType", event.EventType,
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
		)
		return nil
	}
}

func cutVoiceAccess(ctx context.Context, cutter VoiceAccessCutter, event pubsub.Envelope) error {
	switch event.EventType {
	case EventMemberLeft:
		var data MemberLeft
		if err := event.UnmarshalData(&data); err != nil {
			return pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return err
		}
		userID, err := canonicalID(event, "userId", data.UserID)
		if err != nil {
			return err
		}
		return cutter.OnMemberLeft(ctx, voice.MemberLeft{
			ServerID:   serverID,
			UserID:     userID,
			Reason:     memberLeftReason(data.Reason),
			OccurredAt: event.OccurredAt,
		})

	case EventChannelDeleted:
		var data ChannelDeleted
		if err := event.UnmarshalData(&data); err != nil {
			return pubsub.Permanent(err)
		}
		channelID, err := canonicalID(event, "channelId", data.ChannelID)
		if err != nil {
			return err
		}
		return cutter.OnChannelDeleted(ctx, channelID)

	case EventServerDeleted:
		var data ServerDeleted
		if err := event.UnmarshalData(&data); err != nil {
			return pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return err
		}
		return cutter.OnServerDeleted(ctx, serverID)

	case EventServerSuspended:
		var data ServerSuspended
		if err := event.UnmarshalData(&data); err != nil {
			return pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return err
		}
		return cutter.OnServerSuspended(ctx, voice.ServerSuspended{
			ServerID: serverID, OccurredAt: event.OccurredAt,
		})

	case EventPermissionsChanged:
		e, err := voicePermissionsChanged(event)
		if err != nil {
			return err
		}
		return cutter.OnPermissionsChanged(ctx, e)

	case EventUserSuspended:
		var data UserSuspended
		if err := event.UnmarshalData(&data); err != nil {
			return pubsub.Permanent(err)
		}
		userID, err := canonicalID(event, "userId", data.UserID)
		if err != nil {
			return err
		}
		return cutter.OnUserSuspended(ctx, voice.UserSuspended{UserID: userID, OccurredAt: event.OccurredAt})

	default:
		// La cola solo está bindeada a los eventos de arriba.
		return pubsub.Permanent(fmt.Errorf("unexpected event type %s", event.EventType))
	}
}

// voicePermissionsChanged parsea un community.member.permissions-changed. Los
// overrides por canal se ignoran: la voz usa los permisos de servidor.
func voicePermissionsChanged(event pubsub.Envelope) (voice.PermissionsChanged, error) {
	var data PermissionsChanged
	if err := event.UnmarshalData(&data); err != nil {
		return voice.PermissionsChanged{}, pubsub.Permanent(err)
	}
	serverID, err := canonicalID(event, "serverId", data.ServerID)
	if err != nil {
		return voice.PermissionsChanged{}, err
	}
	members := make([]voice.MemberPermissions, 0, len(data.Members))
	for _, m := range data.Members {
		userID, err := canonicalID(event, "members[].userId", m.UserID)
		if err != nil {
			return voice.PermissionsChanged{}, err
		}
		members = append(members, voice.MemberPermissions{UserID: userID, Permissions: m.Permissions})
	}
	return voice.PermissionsChanged{ServerID: serverID, Members: members, OccurredAt: event.OccurredAt}, nil
}

// memberLeftReason traduce el reason de community.member.left al motivo que
// ve el usuario. Ausente o desconocido vale "se fue del servidor".
func memberLeftReason(reason *string) domain.VoiceDisconnectReason {
	if reason == nil {
		return domain.VoiceDisconnectReasonLeftServer
	}
	switch *reason {
	case "kicked":
		return domain.VoiceDisconnectReasonKicked
	case "banned":
		return domain.VoiceDisconnectReasonBanned
	default:
		return domain.VoiceDisconnectReasonLeftServer
	}
}
