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
// Es AuthorizeMember sin la membresía, para quien no la necesita.
func AuthorizeChannel(ctx context.Context, p Projection, channelID, userID string, required int64) (domain.Channel, error) {
	channel, _, err := AuthorizeMember(ctx, p, channelID, userID, required)
	return channel, err
}

// AuthorizeMember hace lo mismo que AuthorizeChannel y además devuelve la
// membresía que leyó, para que quien tiene que mirar algo más de ella (por
// ejemplo si está silenciada, SCRUM-71) no vuelva a leerla: sigue siendo una
// sola lectura de la membresía.
//
// Primero el canal y después la membresía, así un canal inexistente da 404
// antes que 403. Un required de cero solo pide ser miembro activo. Con un
// error, la membresía devuelta es el valor cero.
//
// Los permisos del CP2 son por servidor, así que la respuesta vale para todos
// los canales del servidor. Los permisos por canal (ADR-0012, SCRUM-66)
// cambiarían la lectura por channelOverrides[channelID] ?? permissions, sin
// cambiar a los llamadores.
func AuthorizeMember(ctx context.Context, p Projection, channelID, userID string, required int64) (domain.Channel, domain.MemberAccess, error) {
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
