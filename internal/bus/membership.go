package bus

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Discordia-Grupo-16/pubsub"
)

// EventMembershipChanged es el relevo interno de chat: la instancia que
// aplicó un community.member.joined, .left o .permissions-changed a la
// proyección avisa a todas las instancias que cambió el acceso de un usuario
// a un servidor, para que la que lo tiene conectado actualice sus
// suscripciones en vivo. Lo publica y lo consume solo chat.
const EventMembershipChanged = "chat.membership.changed"

// MembershipChanged es el `data` de chat.membership.changed. No dice si el
// usuario entró o salió a propósito: quien lo recibe relee el estado actual
// de la proyección. Así el relevo no depende del orden de llegada ni de los
// duplicados, y no hace falta un lastEventAt en el hub.
type MembershipChanged struct {
	ServerID string `json:"serverId"`
	UserID   string `json:"userId"`
}

// ConnectedUsers es lo que el relevo necesita del hub de esta instancia.
// *realtime.Hub lo implementa.
type ConnectedUsers interface {
	HasUser(userID string) bool
	SubscribeUser(userID, serverID string)
	UnsubscribeUser(userID, serverID string)
	SubscribeUserNotices(userID, serverID string)
	UnsubscribeUserNotices(userID, serverID string)
}

// MembershipReader responde las dos preguntas que hace el relevo: si este
// usuario tiene que recibir los avisos de este servidor (IsActiveMember) y si
// tiene que recibir sus mensajes (CanViewServer). *repository.ProjectionStore
// lo implementa.
//
// No es solo la membresía: desde el ADR-0011 también pide VIEW_CHANNEL, así
// que a quien le quitan ese permiso se lo desuscribe aunque siga siendo
// miembro. La regla vive en la proyección y no acá, porque es sobre los datos
// y no sobre las conexiones.
type MembershipReader interface {
	CanViewServer(ctx context.Context, serverID, userID string) (bool, error)
	IsActiveMember(ctx context.Context, serverID, userID string) (bool, error)
}

// SubscribeMembershipChanged registra el consumer del relevo en una cola
// POR INSTANCIA: cada instancia tiene que enterarse de todos los cambios,
// porque no sabe de antemano cuál tiene conectado al usuario. No bloquea.
//
// Va en su propia cola y no comparte la de chat.message.sent: este handler
// lee Mongo, y así una lectura lenta no demora los broadcasts de mensajes.
func SubscribeMembershipChanged(ctx context.Context, bus pubsub.Bus, users ConnectedUsers, members MembershipReader, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue:       pubsub.PerInstanceQueue(),
		BindingKeys: []string{EventMembershipChanged},
	}
	if err := bus.Subscribe(ctx, spec, membershipChangedHandler(users, members, logger)); err != nil {
		return fmt.Errorf("subscribe to %s: %w", EventMembershipChanged, err)
	}
	return nil
}

func membershipChangedHandler(users ConnectedUsers, members MembershipReader, logger *slog.Logger) pubsub.Handler {
	return func(ctx context.Context, event pubsub.Envelope) error {
		var data MembershipChanged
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

		// La mayoría de las instancias no tiene a este usuario conectado:
		// se descarta sin tocar Mongo.
		if !users.HasUser(userID) {
			return nil
		}

		member, err := members.IsActiveMember(ctx, serverID, userID)
		if err != nil {
			return err
		}
		// Quien no es miembro no ve nada: no hace falta preguntar por el permiso.
		canView := false
		if member {
			canView, err = members.CanViewServer(ctx, serverID, userID)
			if err != nil {
				return err
			}
		}

		// Los avisos piden ser miembro activo; los mensajes, además,
		// VIEW_CHANNEL (ADR-0019). Quien pierde el permiso deja de recibir
		// mensajes y sigue recibiendo avisos.
		if member {
			users.SubscribeUserNotices(userID, serverID)
		} else {
			users.UnsubscribeUserNotices(userID, serverID)
		}
		if canView {
			users.SubscribeUser(userID, serverID)
		} else {
			users.UnsubscribeUser(userID, serverID)
		}

		logger.Debug("membership relay applied",
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
			"serverId", serverID,
			"userId", userID,
			"subscribed", canView,
			"noticesSubscribed", member,
		)
		return nil
	}
}

// publishMembershipChanged publica el relevo como consecuencia de cause (el
// evento de community): hereda su correlationId y lo usa de causationId.
func publishMembershipChanged(ctx context.Context, bus pubsub.Bus, cause pubsub.Envelope, serverID, userID string) error {
	event, err := pubsub.NewEnvelope(EventMembershipChanged, Producer,
		MembershipChanged{ServerID: serverID, UserID: userID},
		pubsub.WithCause(cause))
	if err != nil {
		return pubsub.Permanent(fmt.Errorf("build %s: %w", EventMembershipChanged, err))
	}
	if err := bus.Publish(ctx, event); err != nil {
		return fmt.Errorf("publish %s: %w", EventMembershipChanged, err)
	}
	return nil
}
