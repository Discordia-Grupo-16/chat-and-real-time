package bus

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// Eventos de community que alimentan las proyecciones locales de autorización
// y moderación. community los publica después de confirmar cada escritura,
// con los payloads del catálogo (discordia-docs/arquitectura/eventos.md);
// testdata/community-events.json tiene envelopes reales, capturados del
// broker.
//
// community.channel.updated no se consume: el nombre y el tipo de un canal
// no cambian quién puede escribir en él (regla del CP1), así que la cola no
// se bindea a ese evento.
const (
	EventChannelCreated     = "community.channel.created"
	EventChannelDeleted     = "community.channel.deleted"
	EventMemberJoined       = "community.member.joined"
	EventMemberLeft         = "community.member.left"
	EventPermissionsChanged = "community.member.permissions-changed"
	EventMemberMuted        = "community.member.muted"
	EventMemberUnmuted      = "community.member.unmuted"
	EventServerDeleted      = "community.server.deleted"
	EventServerSuspended    = "community.server.suspended"
	EventServerReactivated  = "community.server.reactivated"
	EventBannedWordCreated  = "community.banned-word.created"
	EventBannedWordDeleted  = "community.banned-word.deleted"
)

// CommunityProjectionQueue nombra la cola COMPARTIDA de la proyección: las
// N instancias de chat compiten por ella y cada evento lo aplica una sola,
// porque el Mongo es uno y aplicarlo N veces no suma nada. No confundir con
// la cola por instancia de chat.message.sent.
//
// Con SERVICE_NAME=chat es chat.community-projection, el nombre del
// catálogo. Sale del nombre del servicio para que los tests de integración
// declaren la suya y no compitan con un chat de desarrollo por la real.
func CommunityProjectionQueue(serviceName string) string {
	return serviceName + ".community-projection"
}

// ChannelCreated es el `data` de community.channel.created.
type ChannelCreated struct {
	ChannelID string `json:"channelId"`
	ServerID  string `json:"serverId"`
	Name      string `json:"name"`
	Type      string `json:"type"`
}

// ChannelDeleted es el `data` de community.channel.deleted. community manda
// también el serverId, que chat no necesita: el canal se busca por su id.
type ChannelDeleted struct {
	ChannelID string `json:"channelId"`
}

// ServerDeleted es el `data` de community.server.deleted.
type ServerDeleted struct {
	ServerID string `json:"serverId"`
}

// ServerSuspended es el `data` de community.server.suspended.
type ServerSuspended struct {
	ServerID string `json:"serverId"`
}

// ServerReactivated es el `data` de community.server.reactivated.
type ServerReactivated struct {
	ServerID string `json:"serverId"`
}

// BannedWordChanged is the data payload for
// community.banned-word.created and community.banned-word.deleted.
type BannedWordChanged struct {
	ServerID string `json:"serverId"`
	WordID   string `json:"wordId"`
	Word     string `json:"word"`
}

// MemberChanged es el `data` de community.member.joined y de
// community.member.left, que tienen el mismo payload.
type MemberChanged struct {
	ServerID string `json:"serverId"`
	UserID   string `json:"userId"`
}

// PermissionsChanged es el `data` de
// community.member.permissions-changed (ADR-0011). Llega un evento por
// servidor con todos los miembros afectados, no uno por miembro.
type PermissionsChanged struct {
	ServerID string              `json:"serverId"`
	Members  []MemberPermissions `json:"members"`
}

// MemberPermissions es una entrada de PermissionsChanged, con el permiso de
// servidor ya resuelto por community: el OR de los roles del miembro, con el
// owner y ADMINISTRATOR expandidos. chat no rehace ese cálculo ni sabe qué
// permite cada rol (ADR-0011).
type MemberPermissions struct {
	UserID      string `json:"userId"`
	Permissions int64  `json:"permissions"`
	// RoleIDs son los ids de todos los roles que el miembro tiene, el por
	// defecto incluido (SCRUM-47). chat los usa solo para resolver una mención
	// a un rol (<@&roleId>) y nunca para decidir un permiso: eso sale de
	// Permissions.
	//
	// Es un puntero para distinguir los dos casos que importan: nil es un
	// evento publicado antes de SCRUM-47, sin el campo, y no toca los roles ya
	// guardados; una lista vacía es un miembro sin roles, y sí los reemplaza.
	RoleIDs *[]string `json:"roleIds,omitempty"`
	// ChannelOverrides llevaría el permiso efectivo en los canales donde
	// difiere del de servidor (ADR-0012). Todavía no se usa: SCRUM-66 quedó
	// para el CP3 y community no lo manda. Se declara para que el payload
	// completo esté documentado donde se parsea, y porque es compatible
	// hacia atrás: permisos(canal) = ChannelOverrides[canal] ?? Permissions.
	ChannelOverrides map[string]int64 `json:"channelOverrides,omitempty"`
}

// MemberMuted es el `data` de community.member.muted (SCRUM-71). MutedUntil
// llega en UTC con Z; volver a silenciar publica otro evento con el valor nuevo.
type MemberMuted struct {
	ServerID   string    `json:"serverId"`
	UserID     string    `json:"userId"`
	MutedUntil time.Time `json:"mutedUntil"`
}

// MemberUnmuted es el `data` de community.member.unmuted (SCRUM-71). El
// vencimiento natural del silencio no publica nada.
type MemberUnmuted struct {
	ServerID string `json:"serverId"`
	UserID   string `json:"userId"`
}

// AuthorizationProjection es donde se aplican los eventos de autorización de
// community. *repository.ProjectionStore la implementa. applied=false quiere
// decir que el evento era más viejo o igual que el último aplicado a esa
// entidad (repetido o fuera de orden) y se ignoró, que no es un error.
type AuthorizationProjection interface {
	ApplyChannelCreated(ctx context.Context, ch domain.Channel, occurredAt time.Time) (applied bool, err error)
	ApplyChannelDeleted(ctx context.Context, channelID string, occurredAt time.Time) (applied bool, err error)
	ApplyMembership(ctx context.Context, m domain.Membership, occurredAt time.Time) (applied bool, err error)
	// ApplyMemberAccess guarda los permisos del miembro y, si roleIDs no es
	// nil, sus roles, en la misma escritura y con la misma marca de agua.
	ApplyMemberAccess(ctx context.Context, serverID, userID string, permissions int64, roleIDs *[]string, occurredAt time.Time) (applied bool, err error)
	ApplyMemberMute(ctx context.Context, serverID, userID string, mutedUntil *time.Time, occurredAt time.Time) (applied bool, err error)
	ApplyServerDeleted(ctx context.Context, serverID string, occurredAt time.Time) (applied bool, err error)
	ApplyServerSuspended(ctx context.Context, serverID string, occurredAt time.Time) (applied bool, err error)
	ApplyServerReactivated(ctx context.Context, serverID string, occurredAt time.Time) (applied bool, err error)

	// Los ajustes de notificación son de chat (SCRUM-78), pero se borran según
	// lo que cuentan estos eventos. Se declaran acá y no en otra interfaz para
	// que un implementador que se olvide de ellos no compile.
	//
	// ForgetMemberNotificationSettings borra los ajustes de userID en serverID,
	// el del servidor y los de sus canales, solo si la membresía guardada no
	// está activa. Los otros dos borran sin mirar nada: lo borrado no vuelve.
	ForgetMemberNotificationSettings(ctx context.Context, serverID, userID string) error
	ForgetServerNotificationSettings(ctx context.Context, serverID string) error
	ForgetChannelNotificationSettings(ctx context.Context, channelID string) error
}

// BannedWordProjection stores community's server-scoped prohibited-word
// events. *repository.BannedWordStore implements it.
type BannedWordProjection interface {
	ApplyBannedWord(ctx context.Context, serverID, wordID, word string, prohibited bool, occurredAt time.Time) (applied bool, err error)
	ForgetServerBannedWords(ctx context.Context, serverID string) error
}

// SubscribeCommunityProjection registra el consumer de la proyección de
// autorización sobre la cola compartida queue (ver
// CommunityProjectionQueue). No bloquea. bannedWords recibe obligatoriamente
// los eventos de prohibición de palabras en la misma cola compartida y elimina
// las palabras del servidor cuando recibe community.server.deleted.
//
// Los reintentos con backoff, el ack después de procesar y la DLQ
// (<queue>.dlq) los resuelve pubsub: un error de Mongo se reintenta; un
// payload inválido va directo a la DLQ.
func SubscribeCommunityProjection(ctx context.Context, bus pubsub.Bus, queue string, proj AuthorizationProjection, logger *slog.Logger, bannedWords BannedWordProjection) error {
	if bannedWords == nil {
		return fmt.Errorf("banned word projection is not configured")
	}
	spec := pubsub.Subscription{
		Queue: pubsub.SharedQueue(queue),
		BindingKeys: []string{
			EventChannelCreated, EventChannelDeleted,
			EventMemberJoined, EventMemberLeft,
			EventPermissionsChanged,
			EventMemberMuted, EventMemberUnmuted,
			EventServerDeleted, EventServerSuspended, EventServerReactivated,
			EventBannedWordCreated, EventBannedWordDeleted,
		},
	}
	if err := bus.Subscribe(ctx, spec, communityProjectionHandler(bus, proj, logger, bannedWords)); err != nil {
		return fmt.Errorf("subscribe to community events: %w", err)
	}
	return nil
}

func communityProjectionHandler(bus pubsub.Bus, proj AuthorizationProjection, logger *slog.Logger, bannedWords BannedWordProjection) pubsub.Handler {
	return func(ctx context.Context, event pubsub.Envelope) error {
		applied, err := applyCommunityEvent(ctx, bus, proj, event, bannedWords)
		if err != nil {
			return err
		}
		logger.Debug("community event processed",
			"eventType", event.EventType,
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
			"applied", applied,
		)
		return nil
	}
}

func applyCommunityEvent(ctx context.Context, bus pubsub.Bus, proj AuthorizationProjection, event pubsub.Envelope, bannedWords BannedWordProjection) (bool, error) {
	switch event.EventType {
	case EventChannelCreated:
		var data ChannelCreated
		if err := event.UnmarshalData(&data); err != nil {
			return false, pubsub.Permanent(err)
		}
		channelID, err := canonicalID(event, "channelId", data.ChannelID)
		if err != nil {
			return false, err
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return false, err
		}
		return proj.ApplyChannelCreated(ctx, domain.Channel{
			ID:       channelID,
			ServerID: serverID,
			Name:     data.Name,
			Type:     data.Type,
		}, event.OccurredAt)

	case EventChannelDeleted:
		var data ChannelDeleted
		if err := event.UnmarshalData(&data); err != nil {
			return false, pubsub.Permanent(err)
		}
		channelID, err := canonicalID(event, "channelId", data.ChannelID)
		if err != nil {
			return false, err
		}
		applied, err := proj.ApplyChannelDeleted(ctx, channelID, event.OccurredAt)
		if err != nil {
			return false, err
		}
		// Aunque el evento sea viejo o repetido (applied=false): borrar de nuevo
		// no cambia nada, y atarlo a applied perdería el borrado si falló la
		// primera vez y pubsub reintenta (ya no aplica nada en el reintento).
		return applied, proj.ForgetChannelNotificationSettings(ctx, channelID)

	case EventMemberJoined, EventMemberLeft:
		var data MemberChanged
		if err := event.UnmarshalData(&data); err != nil {
			return false, pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return false, err
		}
		userID, err := canonicalID(event, "userId", data.UserID)
		if err != nil {
			return false, err
		}
		status := domain.MembershipActive
		if event.EventType == EventMemberLeft {
			status = domain.MembershipLeft
		}
		applied, err := proj.ApplyMembership(ctx, domain.Membership{
			ServerID: serverID,
			UserID:   userID,
			Status:   status,
		}, event.OccurredAt)
		if err != nil {
			return false, err
		}

		// Al dejar el servidor, sea por irse, por una expulsión o por un baneo,
		// se borran los ajustes de notificación: si vuelve, arranca de cero.
		// Mira la membresía guardada y no el evento, así un left viejo que llega
		// después de un joined nuevo no borra lo que el usuario guardó al volver,
		// y un fallo se reintenta aunque ApplyMembership ya no aplique nada.
		if event.EventType == EventMemberLeft {
			if err := proj.ForgetMemberNotificationSettings(ctx, serverID, userID); err != nil {
				return applied, err
			}
		}

		// Relevo a todas las instancias, para que la que tiene al usuario
		// conectado actualice sus suscripciones. Sale siempre, aunque el
		// evento haya sido viejo (applied=false): si el publish falla,
		// pubsub reintenta este handler, la proyección ya no aplica nada y
		// el relevo sale en el reintento. Como quien lo recibe relee la
		// proyección, un relevo de más no cambia nada.
		if err := publishMembershipChanged(ctx, bus, event, serverID, userID); err != nil {
			return applied, err
		}
		return applied, nil

	case EventPermissionsChanged:
		var data PermissionsChanged
		if err := event.UnmarshalData(&data); err != nil {
			return false, pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return false, err
		}

		// Un evento trae varios miembros y cada uno es independiente:
		// applied es true si al menos uno se aplicó. Si uno falla se
		// devuelve el error y pubsub reintenta el evento entero, que es
		// seguro porque aplicar de nuevo lo ya aplicado no cambia nada.
		anyApplied := false
		for _, member := range data.Members {
			userID, err := canonicalID(event, "members[].userId", member.UserID)
			if err != nil {
				return anyApplied, err
			}
			roleIDs, err := canonicalRoleIDs(event, member.RoleIDs)
			if err != nil {
				return anyApplied, err
			}
			applied, err := proj.ApplyMemberAccess(ctx, serverID, userID, member.Permissions, roleIDs, event.OccurredAt)
			if err != nil {
				return anyApplied, err
			}
			anyApplied = anyApplied || applied

			// El mismo relevo que los cambios de membresía: perder
			// VIEW_CHANNEL tiene que desuscribir la conexión ya abierta, y
			// recuperarlo volver a suscribirla. Quien lo recibe relee la
			// proyección, así que no importa qué cambió.
			if err := publishMembershipChanged(ctx, bus, event, serverID, userID); err != nil {
				return anyApplied, err
			}
		}
		return anyApplied, nil

	case EventMemberMuted, EventMemberUnmuted:
		// Sin relevo chat.membership.changed: el silencio no cambia a qué
		// servidores está suscripta una conexión.
		serverID, userID, mutedUntil, err := memberMuteFromEvent(event)
		if err != nil {
			return false, err
		}
		return proj.ApplyMemberMute(ctx, serverID, userID, mutedUntil, event.OccurredAt)

	case EventServerDeleted:
		var data ServerDeleted
		if err := event.UnmarshalData(&data); err != nil {
			return false, pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return false, err
		}
		applied, err := proj.ApplyServerDeleted(ctx, serverID, event.OccurredAt)
		if err != nil {
			return false, err
		}
		// Sin mirar applied, por lo mismo que en channel.deleted. Un servidor
		// suspendido, en cambio, no borra nada: se puede reactivar.
		if err := proj.ForgetServerNotificationSettings(ctx, serverID); err != nil {
			return applied, err
		}
		if err := bannedWords.ForgetServerBannedWords(ctx, serverID); err != nil {
			return applied, err
		}
		return applied, nil

	case EventServerSuspended:
		var data ServerSuspended
		if err := event.UnmarshalData(&data); err != nil {
			return false, pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return false, err
		}
		return proj.ApplyServerSuspended(ctx, serverID, event.OccurredAt)

	case EventServerReactivated:
		var data ServerReactivated
		if err := event.UnmarshalData(&data); err != nil {
			return false, pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return false, err
		}
		return proj.ApplyServerReactivated(ctx, serverID, event.OccurredAt)

	case EventBannedWordCreated, EventBannedWordDeleted:
		var data BannedWordChanged
		if err := event.UnmarshalData(&data); err != nil {
			return false, pubsub.Permanent(err)
		}
		serverID, err := canonicalID(event, "serverId", data.ServerID)
		if err != nil {
			return false, err
		}
		wordID := strings.TrimSpace(data.WordID)
		if wordID == "" {
			return false, pubsub.Permanent(fmt.Errorf("event %s (%s): wordId is empty", event.EventID, event.EventType))
		}
		word := strings.TrimSpace(data.Word)
		if word == "" {
			return false, pubsub.Permanent(fmt.Errorf("event %s (%s): word is empty", event.EventID, event.EventType))
		}
		if bannedWords == nil {
			return false, fmt.Errorf("banned word projection is not configured")
		}
		return bannedWords.ApplyBannedWord(ctx, serverID, wordID, word, event.EventType == EventBannedWordCreated, event.OccurredAt)

	default:
		// No debería llegar nada más: la cola solo está bindeada a los
		// eventos de arriba.
		return false, pubsub.Permanent(fmt.Errorf("unexpected event type %s", event.EventType))
	}
}

// memberMuteFromEvent parsea community.member.muted y .unmuted a lo que recibe
// ApplyMemberMute: los ids canónicos y mutedUntil, que es nil para unmuted. Un
// muted sin mutedUntil no se puede aplicar ni reintentando, así que es
// permanente. La reusa la cola de voz (SCRUM-71).
func memberMuteFromEvent(event pubsub.Envelope) (serverID, userID string, mutedUntil *time.Time, err error) {
	var data MemberMuted
	if err := event.UnmarshalData(&data); err != nil {
		return "", "", nil, pubsub.Permanent(err)
	}
	serverID, err = canonicalID(event, "serverId", data.ServerID)
	if err != nil {
		return "", "", nil, err
	}
	userID, err = canonicalID(event, "userId", data.UserID)
	if err != nil {
		return "", "", nil, err
	}
	if event.EventType == EventMemberUnmuted {
		return serverID, userID, nil, nil
	}
	if data.MutedUntil.IsZero() {
		return "", "", nil, pubsub.Permanent(fmt.Errorf("event %s (%s): mutedUntil is missing", event.EventID, event.EventType))
	}
	until := data.MutedUntil.UTC()
	return serverID, userID, &until, nil
}

// canonicalID valida que value sea un UUID y lo devuelve en su forma
// canónica (minúsculas). Las claves de la proyección se arman con estos ids
// —el _id de una membresía es "serverId:userId"— y se buscan con los que
// manda el gateway, así que dos grafías del mismo UUID no pueden terminar
// en dos documentos distintos.
func canonicalID(event pubsub.Envelope, field, value string) (string, error) {
	id, err := uuid.Parse(value)
	if err != nil {
		return "", pubsub.Permanent(fmt.Errorf("event %s (%s): %s %q is not a uuid", event.EventID, event.EventType, field, value))
	}
	return id.String(), nil
}

// canonicalRoleIDs valida los roleIds de una entrada y los devuelve en su forma
// canónica, o nil si el evento no traía el campo (uno publicado antes de
// SCRUM-47). Un id que no es un UUID es un evento mal formado: no se arregla
// reintentando.
func canonicalRoleIDs(event pubsub.Envelope, roleIDs *[]string) (*[]string, error) {
	if roleIDs == nil {
		return nil, nil
	}
	out := make([]string, 0, len(*roleIDs))
	for _, raw := range *roleIDs {
		id, err := canonicalID(event, "members[].roleIds[]", raw)
		if err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return &out, nil
}
