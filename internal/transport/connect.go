package transport

import (
	"context"
	"log/slog"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// ActiveServersReader es lo que SubscriptionsOnConnect necesita de la
// proyección. *repository.ProjectionStore lo implementa.
type ActiveServersReader interface {
	// ActiveServers son los servidores cuyos mensajes recibe el usuario.
	ActiveServers(ctx context.Context, userID string) ([]string, error)
	// MemberServers son los servidores cuyos avisos de UI recibe (ADR-0019).
	MemberServers(ctx context.Context, userID string) ([]string, error)
}

// SubscriptionsOnConnect es el realtime.ConnectHandler de producción: al
// abrirse una conexión, la suscribe a los mensajes de los servidores donde el
// usuario es miembro activo con VIEW_CHANNEL, y a los avisos de todos los
// servidores donde es miembro activo (ADR-0019), según la proyección. Así recibe los mensajes
// (y los no leídos) de todos sus servidores desde el primer momento, y al
// reconectar las suscripciones se rearman solas, sin que el cliente tenga
// que recordar nada.
//
// Lo que cambia después de conectarse (unirse o abandonar un servidor) lo
// actualiza el relevo chat.membership.changed del bus.
type SubscriptionsOnConnect struct {
	servers ActiveServersReader
	logger  *slog.Logger
}

// NewSubscriptionsOnConnect arma el handler sobre la proyección.
func NewSubscriptionsOnConnect(servers ActiveServersReader, logger *slog.Logger) *SubscriptionsOnConnect {
	return &SubscriptionsOnConnect{servers: servers, logger: logger}
}

// HandleConnect implementa realtime.ConnectHandler.
func (h *SubscriptionsOnConnect) HandleConnect(ctx context.Context, subs realtime.Subscriber, userID string) error {
	servers, err := h.servers.ActiveServers(ctx, userID)
	if err != nil {
		h.logger.Error("read active servers failed, closing connection", "userId", userID, "error", err)
		return err
	}
	members, err := h.servers.MemberServers(ctx, userID)
	if err != nil {
		h.logger.Error("read member servers failed, closing connection", "userId", userID, "error", err)
		return err
	}
	for _, serverID := range servers {
		subs.Subscribe(serverID)
	}
	for _, serverID := range members {
		subs.SubscribeNotices(serverID)
	}
	h.logger.Debug("connection subscribed", "userId", userID, "servers", len(servers), "noticeServers", len(members))
	return nil
}
