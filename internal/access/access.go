// Package access concentra la regla de acceso a un canal contra la proyección
// local de autorización (SCRUM-137). La usan el envío de mensajes y el token
// de voz (SCRUM-51), así hay una sola regla que extender con los
// permisos del ADR-0011 y el ADR-0012.
package access

import (
	"context"
	"errors"
	"fmt"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// ErrForbidden es un usuario que no es miembro activo del servidor del canal.
var ErrForbidden = errors.New("access: forbidden")

// Projection es lo que la autorización lee de la proyección local.
// *repository.ProjectionStore la implementa.
type Projection interface {
	// Channel devuelve domain.ErrChannelNotFound si el canal no existe o
	// está borrado.
	Channel(ctx context.Context, channelID string) (domain.Channel, error)
	IsActiveMember(ctx context.Context, serverID, userID string) (bool, error)
}

// AuthorizeChannel devuelve el canal si userID puede acceder a él, y si no
// domain.ErrChannelNotFound, ErrForbidden o un error de infraestructura.
// Primero el canal y después la membresía, así un canal inexistente da 404
// antes que 403.
//
// Regla del CP1: ser miembro activo del servidor dueño del canal habilita
// todos sus canales.
// TODO(SCRUM-61): chequear también los bits que pida el llamador, resueltos
// en el canal (channelOverrides[channelID] ?? permissions, ADR-0012).
func AuthorizeChannel(ctx context.Context, p Projection, channelID, userID string) (domain.Channel, error) {
	channel, err := p.Channel(ctx, channelID)
	if errors.Is(err, domain.ErrChannelNotFound) {
		return domain.Channel{}, err
	}
	if err != nil {
		return domain.Channel{}, fmt.Errorf("read channel projection: %w", err)
	}

	member, err := p.IsActiveMember(ctx, channel.ServerID, userID)
	if err != nil {
		return domain.Channel{}, fmt.Errorf("read membership projection: %w", err)
	}
	if !member {
		return domain.Channel{}, ErrForbidden
	}
	return channel, nil
}
