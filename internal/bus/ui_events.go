package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// Eventos que, además de los de la proyección, se traducen a avisos de UI
// (ADR-0017). Los demás (EventChannelCreated, EventMemberJoined, EventServerDeleted, etc.) se
// declaran en community.go.
const (
	// EventAuditEntryRecorded lo publica community después de registrar una
	// acción de moderación en el registro de auditoría. Lleva
	// { serverId, entryId, action }, sin el motivo del baneo.
	EventAuditEntryRecorded = "community.audit-entry.recorded"

	// EventServerCreated lo publica community al crear un servidor. Lleva
	// { serverId, name, ownerId }.
	EventServerCreated = "community.server.created"

	// EventChannelUpdated lo publica community al editar un canal. La
	// proyección de autorización no lo consume (ver community.go), pero el
	// cliente tiene que volver a pedir la lista de canales.
	EventChannelUpdated = "community.channel.updated"

	// EventProfileUpdated lo publica identity al cambiar un perfil. Lleva solo
	// { userId }: por el bus no viaja ningún dato personal.
	EventProfileUpdated = "identity.user.profile-updated"

	// EventIncidentCreated y EventIncidentResolved los publica identity al
	// crear y resolver incidentes.
	EventIncidentCreated  = "identity.incident.created"
	EventIncidentResolved = "identity.incident.resolved"

	// EventOwnershipTransferred lo publica community al aceptarse una
	// transferencia. Lleva { serverId, previousOwnerId, newOwnerId }.
	EventOwnershipTransferred = "community.server.ownership-transferred"

	// EventOwnershipTransferChanged lo publica community cuando cambia la
	// transferencia pendiente de un servidor. Lleva { serverId, fromUserId, toUserId }.
	EventOwnershipTransferChanged = "community.server.ownership-transfer-changed"

	// EventRoleDeleted lo publica community al eliminar un rol. Lleva
	// { serverId, roleId }.
	EventRoleDeleted = "community.role.deleted"

	// EventRolesReordered lo publica community al reordenar la jerarquía de
	// roles de un servidor. Lleva { serverId }.
	EventRolesReordered = "community.server.roles-reordered"
)

// NoticeBroadcaster entrega un aviso a los suscriptos a los avisos de un
// servidor: todos sus miembros activos, tengan o no VIEW_CHANNEL (ADR-0019).
// *realtime.Hub lo implementa.
type NoticeBroadcaster interface {
	BroadcastNotice(serverID string, payload []byte)
}

// UIHub es lo que el consumidor de avisos necesita del hub de esta instancia.
// Los avisos de servidor no salen por Broadcast, que es la suscripción de los
// mensajes. *realtime.Hub lo implementa.
type UIHub interface {
	NoticeBroadcaster
	UserSender
	AllSender
}

// AllSender envía un aviso a todas las conexiones WebSocket de esta instancia.
type AllSender interface {
	BroadcastAll(payload []byte)
}

// UserServersReader da los servidores y miembros necesarios para enrutar los
// avisos UI. *repository.ProjectionStore lo implementa.

// UserServersReader dice a qué servidores tiene que llegar un aviso que
// cambia a un usuario: todos donde es miembro activo, aunque no tenga
// VIEW_CHANNEL (ADR-0019). *repository.ProjectionStore lo implementa.
type UserServersReader interface {
	ActiveServers(ctx context.Context, userID string) ([]string, error)
	ServerMembers(ctx context.Context, serverID string) ([]string, error)
	MemberServers(ctx context.Context, userID string) ([]string, error)
	// MembersWithPermission devuelve los miembros activos de serverID cuyo
	// bitmask tiene todos los bits de permission. community ya lo manda
	// expandido para el owner y para ADMINISTRATOR.
	MembersWithPermission(ctx context.Context, serverID string, permission int64) ([]string, error)
}

// SubscribeUIEvents registra el consumer que traduce los eventos de community
// e identity a InvalidateFrame para los clientes conectados a esta instancia
// (ADR-0017). No bloquea.
//
// Usa una cola POR INSTANCIA, y propia, por la misma razón que
// identity.user.suspended: los sockets del usuario pueden estar en cualquier
// instancia, así que todas tienen que ver cada evento. Con una cola
// compartida lo recibiría una sola y en local (una instancia) andaría
// perfecto. No se mezcla con la cola de la proyección, que sí es compartida
// porque escribe en un Mongo único: RabbitMQ le entrega una copia a cada cola
// bindeada, así que ninguna le saca nada a la otra. Tampoco con la de
// chat.message.sent, para que una lectura lenta no demore los broadcasts.
//
// No escribe en Mongo. Lee la proyección para los avisos de perfil, de
// servidor eliminado y de cambios de estado de servidor.
func SubscribeUIEvents(ctx context.Context, bus pubsub.Bus, hub UIHub, servers UserServersReader, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue: pubsub.PerInstanceQueue(),
		BindingKeys: []string{
			EventServerCreated,
			EventChannelCreated, EventChannelUpdated, EventChannelDeleted,
			EventMemberJoined, EventMemberLeft,
			EventPermissionsChanged,
			EventMemberMuted, EventMemberUnmuted,
			EventProfileUpdated,
			EventIncidentCreated, EventIncidentResolved,
			EventServerDeleted, EventServerSuspended, EventServerReactivated,
			EventOwnershipTransferred, EventOwnershipTransferChanged,
			EventRoleDeleted, EventRolesReordered,
			EventReportCreated, EventReportReviewed,
			EventAuditEntryRecorded,
		},
	}
	if err := bus.Subscribe(ctx, spec, uiEventsHandler(hub, servers, logger)); err != nil {
		return fmt.Errorf("subscribe to ui events: %w", err)
	}
	return nil
}

// delivery es un aviso y a quién va: a los suscriptos a un servidor o a todas
// las conexiones de un usuario, nunca a los dos.
type delivery struct {
	serverID             string
	userID               string
	broadcastAll         bool
	frame                realtime.InvalidateFrame
	includeEmptyServerID bool
}

func uiEventsHandler(hub UIHub, servers UserServersReader, logger *slog.Logger) pubsub.Handler {
	return func(ctx context.Context, event pubsub.Envelope) error {
		var (
			deliveries []delivery
			err        error
		)
		switch event.EventType {
		case EventProfileUpdated:
			deliveries, err = profileDeliveries(ctx, servers, event)
		case EventServerDeleted:
			deliveries, err = serverDeletedDeliveries(ctx, servers, event)
		case EventServerSuspended:
			deliveries, err = serverSuspendedDeliveries(ctx, servers, event)
		case EventServerReactivated:
			deliveries, err = serverReactivatedDeliveries(ctx, servers, event)
		case EventReportCreated, EventReportReviewed:
			deliveries, err = reportDeliveries(ctx, servers, event)
		case EventAuditEntryRecorded:
			deliveries, err = auditEntryDeliveries(ctx, servers, event)
		default:
			deliveries, err = translate(event)
		}
		if err != nil {
			return err
		}

		for _, d := range deliveries {
			var payload []byte
			if d.includeEmptyServerID {
				payload, err = json.Marshal(struct {
					Type      string   `json:"type"`
					ServerID  string   `json:"serverId"`
					Resources []string `json:"resources"`
				}{
					Type: d.frame.Type, ServerID: d.frame.ServerID, Resources: d.frame.Resources,
				})
			} else {
				payload, err = json.Marshal(d.frame)
			}
			if err != nil {
				return pubsub.Permanent(fmt.Errorf("marshal invalidate frame for %s: %w", event.EventType, err))
			}
			if d.userID != "" {
				hub.SendToUser(d.userID, payload)
			} else if d.broadcastAll {
				hub.BroadcastAll(payload)
			} else {
				hub.BroadcastNotice(d.serverID, payload)
			}
		}

		// Siempre nil cuando se llegó hasta acá: no tener conexiones de nadie
		// es el caso normal en N-1 instancias, y reintentar no cambiaría
		// nada. Un duplicado o un evento fuera de orden repite un aviso que
		// provoca una relectura: no hay estado que corromper.
		logger.Debug("ui notices sent",
			"eventType", event.EventType,
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
			"notices", len(deliveries),
		)
		return nil
	}
}

func serverDeletedDeliveries(ctx context.Context, servers UserServersReader, event pubsub.Envelope) ([]delivery, error) {
	var data ServerDeleted
	if err := event.UnmarshalData(&data); err != nil {
		return nil, pubsub.Permanent(err)
	}
	serverID, err := canonicalID(event, "serverId", data.ServerID)
	if err != nil {
		return nil, err
	}
	userIDs, err := servers.ServerMembers(ctx, serverID)
	if err != nil {
		return nil, fmt.Errorf("read members of deleted server: %w", err)
	}
	deliveries := make([]delivery, 0, len(userIDs))
	for _, userID := range userIDs {
		deliveries = append(deliveries, userNotice(userID, serverID, realtime.ResourceServer, realtime.ResourceServers))
	}
	return deliveries, nil
}

// reportDeliveries avisa reports a cada moderador del servidor, uno por uno
// con SendToUser (ADR-0021). Nunca por BroadcastNotice: los demás miembros no
// tienen que enterarse ni de que hubo actividad de reportes.
func reportDeliveries(ctx context.Context, servers UserServersReader, event pubsub.Envelope) ([]delivery, error) {
	var data struct {
		ServerID string `json:"serverId"`
	}
	if err := event.UnmarshalData(&data); err != nil {
		return nil, pubsub.Permanent(err)
	}
	serverID, err := canonicalID(event, "serverId", data.ServerID)
	if err != nil {
		return nil, err
	}
	moderators, err := servers.MembersWithPermission(ctx, serverID, domain.PermissionModerateMembers)
	if err != nil {
		return nil, fmt.Errorf("read moderators of server %s: %w", serverID, err)
	}
	deliveries := make([]delivery, 0, len(moderators))
	for _, userID := range moderators {
		deliveries = append(deliveries, userNotice(userID, serverID, realtime.ResourceReports))
	}
	return deliveries, nil
}

// auditEntryDeliveries avisa auditLog a cada miembro con VIEW_AUDIT_LOG, uno
// por uno con SendToUser. Nunca por BroadcastNotice: el afectado y los demás
// miembros no tienen que enterarse de que la sanción quedó registrada. Si no
// hay nadie con el bit no manda nada: la entrada queda guardada igual, y un
// duplicado solo provoca una relectura.
func auditEntryDeliveries(ctx context.Context, servers UserServersReader, event pubsub.Envelope) ([]delivery, error) {
	var data struct {
		ServerID string `json:"serverId"`
	}
	if err := event.UnmarshalData(&data); err != nil {
		return nil, pubsub.Permanent(err)
	}
	serverID, err := canonicalID(event, "serverId", data.ServerID)
	if err != nil {
		return nil, err
	}
	viewers, err := servers.MembersWithPermission(ctx, serverID, domain.PermissionViewAuditLog)
	if err != nil {
		return nil, fmt.Errorf("read audit log viewers of server %s: %w", serverID, err)
	}
	deliveries := make([]delivery, 0, len(viewers))
	for _, userID := range viewers {
		deliveries = append(deliveries, userNotice(userID, serverID, realtime.ResourceAuditLog))
	}
	return deliveries, nil
}

func serverSuspendedDeliveries(ctx context.Context, servers UserServersReader, event pubsub.Envelope) ([]delivery, error) {
	var data ServerSuspended
	if err := event.UnmarshalData(&data); err != nil {
		return nil, pubsub.Permanent(err)
	}
	serverID, err := canonicalID(event, "serverId", data.ServerID)
	if err != nil {
		return nil, err
	}
	userIDs, err := servers.ServerMembers(ctx, serverID)
	if err != nil {
		return nil, fmt.Errorf("read members of suspended server: %w", err)
	}
	deliveries := make([]delivery, 0, len(userIDs))
	for _, userID := range userIDs {
		d := userNotice(userID, "", realtime.ResourceServer, realtime.ResourceServers)
		d.includeEmptyServerID = true
		deliveries = append(deliveries, d)
	}
	return deliveries, nil
}

func serverReactivatedDeliveries(ctx context.Context, servers UserServersReader, event pubsub.Envelope) ([]delivery, error) {
	var data ServerReactivated
	if err := event.UnmarshalData(&data); err != nil {
		return nil, pubsub.Permanent(err)
	}
	serverID, err := canonicalID(event, "serverId", data.ServerID)
	if err != nil {
		return nil, err
	}
	userIDs, err := servers.ServerMembers(ctx, serverID)
	if err != nil {
		return nil, fmt.Errorf("read members of reactivated server: %w", err)
	}
	deliveries := make([]delivery, 0, len(userIDs))
	for _, userID := range userIDs {
		d := userNotice(userID, "", realtime.ResourceServer, realtime.ResourceServers)
		d.includeEmptyServerID = true
		deliveries = append(deliveries, d)
	}
	return deliveries, nil
}

// translate arma los avisos de un evento de community, sin tocar el hub ni la
// base. Un evento que no produce avisos (o que este consumer no conoce)
// devuelve nil; uno cuyo payload no sirve, pubsub.Permanent.
//
// identity.user.profile-updated queda afuera porque necesita leer la
// proyección: ver profileDeliveries.
func translate(event pubsub.Envelope) ([]delivery, error) {
	switch event.EventType {
	case EventChannelCreated, EventChannelUpdated, EventChannelDeleted:
		var data struct {
			ServerID string `json:"serverId"`
		}
		if err := event.UnmarshalData(&data); err != nil {
			return nil, pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return nil, err
		}
		return []delivery{serverNotice(serverID, realtime.ResourceChannels)}, nil

	case EventMemberJoined, EventMemberLeft:
		var data struct {
			ServerID string `json:"serverId"`
			UserID   string `json:"userId"`
			Reason   string `json:"reason"`
		}
		if err := event.UnmarshalData(&data); err != nil {
			return nil, pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return nil, err
		}
		userID, err := canonicalID(event, "userId", data.UserID)
		if err != nil {
			return nil, err
		}

		resources := []string{realtime.ResourceMembers}
		// Un baneo también cambia la lista de baneos. Un reason que no se
		// conoce se trata como "left" (eventos.md, nota 3).
		if event.EventType == EventMemberLeft && data.Reason == "banned" {
			resources = append(resources, realtime.ResourceBans)
		}
		// Al afectado le va un aviso propio y no solo el del servidor: el
		// relevo chat.membership.changed lo desuscribe de forma asincrónica,
		// así que el Broadcast puede llegarle o no. Si le llegan los dos, solo
		// relee.
		return []delivery{
			serverNotice(serverID, resources...),
			userNotice(userID, "", realtime.ResourceServers),
		}, nil

	case EventPermissionsChanged:
		var data PermissionsChanged
		if err := event.UnmarshalData(&data); err != nil {
			return nil, pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return nil, err
		}
		out := make([]delivery, 0, len(data.Members))
		for _, m := range data.Members {
			userID, err := canonicalID(event, "userId", m.UserID)
			if err != nil {
				return nil, err
			}
			// Por usuario y no por servidor: quien pierde VIEW_CHANNEL queda
			// desuscripto del servidor y igual tiene que enterarse. Se suma
			// channels porque GET /servers/{id} devuelve canales y permisos
			// juntos, y el permiso decide qué canales ve cada uno (ADR-0011).
			out = append(out, userNotice(userID, serverID, realtime.ResourcePermissions, realtime.ResourceChannels))
		}
		return out, nil

	case EventMemberMuted, EventMemberUnmuted:
		// Mismo parseo que la proyección. members a todo el servidor para que
		// los moderadores vean quién está silenciado; permissions al afectado,
		// que relee GET /servers/{id} y recibe my_muted_until. El aviso no
		// lleva el dato: es de community (ADR-0017).
		serverID, userID, _, err := memberMuteFromEvent(event)
		if err != nil {
			return nil, err
		}
		return []delivery{
			serverNotice(serverID, realtime.ResourceMembers),
			userNotice(userID, serverID, realtime.ResourcePermissions),
		}, nil

	case EventServerCreated:
		var data struct {
			OwnerID string `json:"ownerId"`
		}
		if err := event.UnmarshalData(&data); err != nil {
			return nil, pubsub.Permanent(err)
		}
		ownerID, err := canonicalID(event, "ownerId", data.OwnerID)
		if err != nil {
			return nil, err
		}
		// A las otras sesiones del dueño, que no crearon el servidor.
		return []delivery{userNotice(ownerID, "", realtime.ResourceServers)}, nil

	case EventIncidentCreated, EventIncidentResolved:
		return []delivery{{
			broadcastAll: true,
			frame: realtime.InvalidateFrame{
				Type:      realtime.FrameTypeInvalidate,
				Resources: []string{realtime.ResourceIncidents},
			},
		}}, nil

	case EventRoleDeleted:
		var data struct {
			ServerID string `json:"serverId"`
		}
		if err := event.UnmarshalData(&data); err != nil {
			return nil, pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return nil, err
		}
		// El rol desaparece de la lista de roles y de los roles de cada
		// miembro. Los permisos de quienes lo tenían llegan aparte, por
		// permissions-changed y por usuario.
		return []delivery{serverNotice(serverID, realtime.ResourceRoles, realtime.ResourceMembers)}, nil

	case EventRolesReordered:
		var data struct {
			ServerID string `json:"serverId"`
		}
		if err := event.UnmarshalData(&data); err != nil {
			return nil, pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return nil, err
		}
		// Cambia el orden de la lista de roles y el de los roles de cada
		// miembro, y con él quién puede actuar sobre quién. Los permisos de
		// nadie cambian, así que no hay aviso por usuario.
		return []delivery{serverNotice(serverID, realtime.ResourceRoles, realtime.ResourceMembers)}, nil

	case EventOwnershipTransferred:
		var data struct {
			ServerID string `json:"serverId"`
		}
		if err := event.UnmarshalData(&data); err != nil {
			return nil, pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return nil, err
		}
		// Todos los miembros tienen que ver la corona en el nuevo owner. Los
		// permisos de los dos llegan por permissions-changed, por usuario.
		return []delivery{serverNotice(serverID, realtime.ResourceServer)}, nil

	case EventOwnershipTransferChanged:
		var data struct {
			ServerID   string `json:"serverId"`
			FromUserID string `json:"fromUserId"`
			ToUserID   string `json:"toUserId"`
		}
		if err := event.UnmarshalData(&data); err != nil {
			return nil, pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return nil, err
		}
		toUserID, err := canonicalID(event, "toUserId", data.ToUserID)
		if err != nil {
			return nil, err
		}
		fromUserID, err := canonicalID(event, "fromUserId", data.FromUserID)
		if err != nil {
			return nil, err
		}
		// Por usuario y no por servidor: es de ellos dos, y el destinatario
		// relee sus pendientes y el owner la última transferencia del servidor.
		return []delivery{
			userNotice(toUserID, serverID, realtime.ResourceOwnershipTransfers),
			userNotice(fromUserID, serverID, realtime.ResourceOwnershipTransfers),
		}, nil
	}
	return nil, nil
}

// profileDeliveries arma los avisos de identity.user.profile-updated: uno al
// propio usuario para que relea su perfil, y uno por servidor para los demás,
// que tienen que releer los miembros sin el perfil viejo en el caché.
func profileDeliveries(ctx context.Context, servers UserServersReader, event pubsub.Envelope) ([]delivery, error) {
	var data struct {
		UserID string `json:"userId"`
	}
	if err := event.UnmarshalData(&data); err != nil {
		return nil, pubsub.Permanent(err)
	}
	userID, err := canonicalID(event, "userId", data.UserID)
	if err != nil {
		return nil, err
	}

	// Es la única lectura de este consumer, y una por instancia: editar un
	// perfil es raro. Van todos los servidores donde es miembro activo, también
	// los que no puede ver: sus miembros lo ven en la lista de miembros
	// (ADR-0019).
	serverIDs, err := servers.MemberServers(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("read servers of the user: %w", err)
	}

	out := make([]delivery, 0, 1+len(serverIDs))
	out = append(out, userNotice(userID, "", realtime.ResourceProfile))
	for _, serverID := range serverIDs {
		d := serverNotice(serverID, realtime.ResourceMembers)
		d.frame.UserID = userID
		out = append(out, d)
	}
	return out, nil
}

func serverNotice(serverID string, resources ...string) delivery {
	return delivery{
		serverID: serverID,
		frame: realtime.InvalidateFrame{
			Type:      realtime.FrameTypeInvalidate,
			ServerID:  serverID,
			Resources: resources,
		},
	}
}

// userNotice va a todas las conexiones de userID. serverID puede ir vacío
// cuando los recursos no son de un servidor (servers, profile).
func userNotice(userID, serverID string, resources ...string) delivery {
	return delivery{
		userID: userID,
		frame: realtime.InvalidateFrame{
			Type:      realtime.FrameTypeInvalidate,
			ServerID:  serverID,
			Resources: resources,
		},
	}
}
