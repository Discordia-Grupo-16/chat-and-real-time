package bus

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// Eventos de community que alimentan la proyección local de autorización
// (SCRUM-137). community los publica después de confirmar cada escritura,
// con los payloads del catálogo (discordia-docs/arquitectura/eventos.md);
// testdata/community-events.json tiene envelopes reales, capturados del
// broker.
//
// community.channel.updated no se consume: el nombre y el tipo de un canal
// no cambian quién puede escribir en él (regla del CP1), así que la cola no
// se bindea a ese evento.
const (
	EventChannelCreated = "community.channel.created"
	EventChannelDeleted = "community.channel.deleted"
	EventMemberJoined   = "community.member.joined"
	EventMemberLeft     = "community.member.left"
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

// MemberChanged es el `data` de community.member.joined y de
// community.member.left, que tienen el mismo payload.
type MemberChanged struct {
	ServerID string `json:"serverId"`
	UserID   string `json:"userId"`
}

// AuthorizationProjection es donde se aplican los eventos de community.
// *repository.ProjectionStore la implementa. applied=false quiere decir que
// el evento era más viejo o igual que el último aplicado a esa entidad
// (repetido o fuera de orden) y se ignoró, que no es un error.
type AuthorizationProjection interface {
	ApplyChannelCreated(ctx context.Context, ch domain.Channel, occurredAt time.Time) (applied bool, err error)
	ApplyChannelDeleted(ctx context.Context, channelID string, occurredAt time.Time) (applied bool, err error)
	ApplyMembership(ctx context.Context, m domain.Membership, occurredAt time.Time) (applied bool, err error)
}

// SubscribeCommunityProjection registra el consumer de la proyección de
// autorización sobre la cola compartida queue (ver
// CommunityProjectionQueue). No bloquea.
//
// Los reintentos con backoff, el ack después de procesar y la DLQ
// (<queue>.dlq) los resuelve pubsub: un error de Mongo se reintenta; un
// payload inválido va directo a la DLQ.
func SubscribeCommunityProjection(ctx context.Context, bus pubsub.Bus, queue string, proj AuthorizationProjection, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue:       pubsub.SharedQueue(queue),
		BindingKeys: []string{EventChannelCreated, EventChannelDeleted, EventMemberJoined, EventMemberLeft},
	}
	if err := bus.Subscribe(ctx, spec, communityProjectionHandler(bus, proj, logger)); err != nil {
		return fmt.Errorf("subscribe to community events: %w", err)
	}
	return nil
}

func communityProjectionHandler(bus pubsub.Bus, proj AuthorizationProjection, logger *slog.Logger) pubsub.Handler {
	return func(ctx context.Context, event pubsub.Envelope) error {
		applied, err := applyCommunityEvent(ctx, bus, proj, event)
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

func applyCommunityEvent(ctx context.Context, bus pubsub.Bus, proj AuthorizationProjection, event pubsub.Envelope) (bool, error) {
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
		return proj.ApplyChannelDeleted(ctx, channelID, event.OccurredAt)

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

	default:
		// No debería llegar nada más: la cola solo está bindeada a los
		// eventos de arriba.
		return false, pubsub.Permanent(fmt.Errorf("unexpected event type %s", event.EventType))
	}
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
