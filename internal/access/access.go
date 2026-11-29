// Package access concentra la regla de acceso a un canal contra la proyección
// local de autorización (SCRUM-137). La usan el envío de mensajes y el token
// de voz (SCRUM-51), así la regla y los permisos del ADR-0011 se leen en un
// solo lugar.
package access

import (
	"context"
	"errors"
	"fmt"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// ErrForbidden es un usuario que no es miembro activo del servidor del canal
// o que no tiene los permisos que pide el llamador.
var ErrForbidden = errors.New("access: forbidden")

// Projection es lo que la autorización lee de la proyección local.
// *repository.ProjectionStore la implementa.
type Projection interface {
	// Channel devuelve domain.ErrChannelNotFound si el canal no existe o
	// está borrado.
	Channel(ctx context.Context, channelID string) (domain.Channel, error)
	// MemberAccess devuelve el estado de la membresía y el bitmask resuelto
	// por community en una sola lectura: viven en el mismo documento y esto
	// corre por cada mensaje enviado.
	MemberAccess(ctx context.Context, serverID, userID string) (domain.MemberAccess, error)
	// IsServerSuspended reports whether community suspended serverID.
	IsServerSuspended(ctx context.Context, serverID string) (bool, error)
}

// AuthorizeChannel devuelve el canal si userID es miembro activo del servidor
// del canal y tiene todos los bits de required, y si no
// domain.ErrChannelNotFound, ErrForbidden o un error de infraestructura.
// Primero el canal y después la membresía, así un canal inexistente da 404
// antes que 403. Un required de cero solo pide ser miembro activo.
//
// Los permisos del CP2 son por servidor, así que la respuesta vale para todos
// los canales del servidor. Los permisos por canal (ADR-0012, SCRUM-66)
// cambiarían la lectura por channelOverrides[channelID] ?? permissions, sin
// cambiar a los llamadores.
func AuthorizeChannel(ctx context.Context, p Projection, channelID, userID string, required int64) (domain.Channel, error) {
	channel, _, err := AuthorizeChannelMember(ctx, p, channelID, userID, required)
	return channel, err
}

// AuthorizeChannelMember es AuthorizeChannel y además devuelve el acceso del
// usuario que ya leyó, para no volver a leer la membresía. Lo necesitan dos
// usos:
//   - las menciones (SCRUM-47): quien envía o edita un mensaje tiene que tener
//     MENTION_EVERYONE para mencionar a un rol o a todos, y ese bit viene en el
//     mismo documento que la membresía que se acaba de autorizar.
//   - el silencio (SCRUM-71): el envío, la edición y el token de voz miran si
//     el miembro está silenciado (mutedUntil) en esa misma lectura.
func AuthorizeChannelMember(ctx context.Context, p Projection, channelID, userID string, required int64) (domain.Channel, domain.MemberAccess, error) {
	channel, err := p.Channel(ctx, channelID)
	if errors.Is(err, domain.ErrChannelNotFound) {
		return domain.Channel{}, domain.MemberAccess{}, err
	}
	if err != nil {
		return domain.Channel{}, domain.MemberAccess{}, fmt.Errorf("read channel projection: %w", err)
	}

	member, err := p.MemberAccess(ctx, channel.ServerID, userID)
	if err != nil {
		return domain.Channel{}, domain.MemberAccess{}, fmt.Errorf("read membership projection: %w", err)
	}
	if !member.Active || !domain.HasPermission(member.Permissions, required) {
		return domain.Channel{}, domain.MemberAccess{}, ErrForbidden
	}
	return channel, member, nil
}
