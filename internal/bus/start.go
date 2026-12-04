package bus

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Discordia-Grupo-16/pubsub"
)

// Hub es lo que Start necesita del hub de tiempo real de esta instancia.
// *realtime.Hub lo implementa.
type Hub interface {
	Broadcaster
	NoticeBroadcaster
	UserSender
	AllSender
	ConnectedUsers
	UserCloser
}

// Projection es lo que Start necesita de la proyección de autorización.
// *repository.ProjectionStore la implementa.
type Projection interface {
	AuthorizationProjection
	MembershipReader
	UserServersReader
}

// Start conecta al broker con la configuración del entorno (SERVICE_NAME,
// RABBITMQ_URL, ver README) y deja corriendo los consumers de chat:
//   - chat.message.sent, cola por instancia: fan-out a las conexiones de hub.
//   - chat.message.updated, cola por instancia: lo mismo para las ediciones.
//   - chat.message.deleted, cola por instancia: lo mismo para los borrados.
//   - Los eventos de community, cola compartida: alimentan proj y relevan
//     cada cambio de membresía como chat.membership.changed. member.muted y
//     member.unmuted (SCRUM-71) solo actualizan mutedUntil en proj: no cambian
//     las suscripciones, así que no publican el relevo.
//   - chat.membership.changed, cola por instancia: actualiza las
//     suscripciones de hub.
//   - chat.voice-access, cola compartida: corta las llamadas de voz de quien
//     pierde el acceso y, con member.muted y member.unmuted (SCRUM-71), vuelve
//     a evaluar su permiso de publicar: aplica el evento a proj antes de leerla,
//     porque las dos colas lo reciben sin orden entre ellas. Solo si voiceCutter
//     no es nil; sin la voz configurada no se registra, así la cola no se
//     declara ni junta eventos.
//   - identity.user.suspended, cola por instancia: cierra con 4403 las
//     conexiones de hub del usuario suspendido.
//   - chat.voice.participants-changed, cola por instancia: fan-out a las
//     conexiones de hub del frame voice-participants.updated.
//   - Los eventos de community e identity que cambian lo que el front tiene
//     cargado, cola por instancia: los traduce a avisos de invalidación
//     (ADR-0017).
//   - community.server.suspended bloquea los envíos, corta las sesiones de voz
//     y avisa a los miembros sin borrar la proyección ni los mensajes.
//   - chat.read-state.updated, cola por instancia: lleva el estado de lectura
//     a las conexiones del usuario en hub.
//   - chat.notification-settings.updated, cola por instancia: lleva el ajuste
//     de notificación a las conexiones del usuario en hub (SCRUM-78).
//   - chat.report-snapshots, cola compartida: guarda en snapshots la copia de
//     cada mensaje reportado, leído de messages (ADR-0021). Solo si snapshots
//     no es nil.
//   - chat.presence.changed, cola por instancia: lleva el estado de actividad
//     a los miembros de hub que comparten un servidor con el usuario.
//
// Falla si el broker no está disponible: un servicio de tiempo real que
// arranca sin bus no entrega nada, y conviene enterarse al arrancar y no con
// el primer mensaje.
//
// Devuelve el cliente para que el caller lo cierre en el shutdown y para
// armar el Publisher sobre él.
func Start(ctx context.Context, hub Hub, proj Projection, voiceCutter VoiceAccessCutter, messages SnapshotMessages, snapshots SnapshotWriter, logger *slog.Logger, bannedWords BannedWordProjection) (*pubsub.Client, error) {
	if bannedWords == nil {
		return nil, fmt.Errorf("banned word projection is not configured")
	}

	cfg, err := pubsub.LoadConfig()
	if err != nil {
		return nil, fmt.Errorf("load pubsub config: %w", err)
	}

	client, err := pubsub.Connect(ctx, cfg, pubsub.WithLogger(logger))
	if err != nil {
		return nil, fmt.Errorf("connect to bus: %w", err)
	}

	if err := SubscribeMessageSent(ctx, client, hub, logger); err != nil {
		_ = client.Close()
		return nil, err
	}
	if err := SubscribeMessageUpdated(ctx, client, hub, logger); err != nil {
		_ = client.Close()
		return nil, err
	}
	if err := SubscribeMessageDeleted(ctx, client, hub, logger); err != nil {
		_ = client.Close()
		return nil, err
	}
	if err := SubscribeMessageReactions(ctx, client, hub, logger); err != nil {
		_ = client.Close()
		return nil, err
	}
	if err := SubscribeCommunityProjection(ctx, client, CommunityProjectionQueue(cfg.ServiceName), proj, logger, bannedWords); err != nil {
		_ = client.Close()
		return nil, err
	}
	if err := SubscribeMembershipChanged(ctx, client, hub, proj, logger); err != nil {
		_ = client.Close()
		return nil, err
	}
	if voiceCutter != nil {
		if err := SubscribeVoiceAccess(ctx, client, VoiceAccessQueue(cfg.ServiceName), voiceCutter, proj, logger); err != nil {
			_ = client.Close()
			return nil, err
		}
	}
	if snapshots != nil {
		if err := SubscribeReportSnapshots(ctx, client, ReportSnapshotsQueue(cfg.ServiceName), messages, snapshots, logger); err != nil {
			_ = client.Close()
			return nil, err
		}
	}
	if err := SubscribeUserSuspended(ctx, client, hub, logger); err != nil {
		_ = client.Close()
		return nil, err
	}
	if err := SubscribeUIEvents(ctx, client, hub, proj, logger); err != nil {
		_ = client.Close()
		return nil, err
	}

	if err := SubscribeVoiceParticipantsChanged(ctx, client, hub, logger); err != nil {
		_ = client.Close()
		return nil, err
	}

	if err := SubscribeReadStates(ctx, client, hub, logger); err != nil {
		_ = client.Close()
		return nil, err
	}

	if err := SubscribeNotificationSettings(ctx, client, hub, logger); err != nil {
		_ = client.Close()
		return nil, err
	}

	if err := SubscribePresence(ctx, client, hub, proj, logger); err != nil {
		_ = client.Close()
		return nil, err
	}

	logger.Info("bus ready", "exchange", cfg.Exchange)
	return client, nil
}
