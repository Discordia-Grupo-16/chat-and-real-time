package domain

import (
	"errors"
	"time"
)

// Channel es un canal según la proyección local de autorización: la copia
// de chat, alimentada por los eventos de community (SCRUM-137). chat no lee
// la base de community.
type Channel struct {
	ID       string
	ServerID string
	Name     string
	Type     string
}

// MembershipStatus es el estado de un usuario en un servidor. Un miembro que
// se va queda como left en vez de borrarse: si se borrara, un member.joined
// viejo que llega tarde lo volvería a dar de alta.
type MembershipStatus string

const (
	MembershipActive MembershipStatus = "active"
	MembershipLeft   MembershipStatus = "left"
)

// Membership es la relación usuario–servidor según la proyección local.
type Membership struct {
	ServerID string
	UserID   string
	Status   MembershipStatus
}

// MemberAccess es lo que la autorización necesita saber de una membresía: si
// está activa y qué permisos tiene. Van juntos porque viven en el mismo
// documento, y el envío de mensajes los pregunta en el camino caliente: pedir
// uno y después el otro eran dos lecturas de Mongo por mensaje.
//
// Un cero en Permissions es "sin permisos" y no "sin opinión", igual que en la
// proyección: a ese miembro todavía no le llegó ningún permissions-changed.
//
// MutedUntil es el instante en que vence el silencio de moderación (SCRUM-71),
// en UTC, o nil si no hay silencio. Se guarda el instante y no un flag: lo que
// cambia al vencer es el resultado de compararlo con la hora, no un dato.
type MemberAccess struct {
	Active      bool
	Permissions int64
	MutedUntil  *time.Time
}

// IsMuted indica si el miembro está silenciado en now. Es el único lugar donde
// se escribe la comparación: en el instante exacto del vencimiento ya no está
// silenciado.
func (m MemberAccess) IsMuted(now time.Time) bool {
	return m.MutedUntil != nil && now.Before(*m.MutedUntil)
}

// ErrChannelNotFound es un canal que no existe en la proyección o que está
// borrado.
var ErrChannelNotFound = errors.New("channel not found")

// Permisos de un servidor (ADR-0011). Solo los que chat chequea; el
// catálogo completo es el schema Permission del contrato de community
// (discordia-docs/arquitectura/contratos/community.yaml).
//
// Los valores están fijos en los dos lados. Si uno se corre de lugar, chat
// deja de entender lo que llega sin que falle nada, así que no se calculan
// ni se derivan: se copian del ADR.
const (
	PermissionViewChannel  int64 = 1 << 0
	PermissionSendMessages int64 = 1 << 1
	// PermissionConnect permite entrar a un canal de voz.
	PermissionConnect int64 = 1 << 2
	// PermissionManageMessages permite borrar mensajes de otros (SCRUM-45). No
	// está en el rol por defecto: es de moderación.
	PermissionManageMessages int64 = 1 << 9
	// PermissionAddReactions permite reaccionar a los mensajes (SCRUM-49).
	// Está en el rol por defecto.
	PermissionAddReactions int64 = 1 << 11
	// PermissionMentionEveryone permite mencionar a todo el servidor y a un
	// rol (SCRUM-47). Sin él, esas menciones quedan como texto.
	PermissionMentionEveryone int64 = 1 << 12
	// PermissionAttachFiles permite adjuntar archivos a un mensaje
	// (SCRUM-48). Está en el rol por defecto.
	PermissionAttachFiles int64 = 1 << 13
	// PermissionModerateMembers deja ver y revisar los reportes del servidor:
	// chat lo chequea al servir las copias de los mensajes reportados y para
	// saber a quién avisar (ADR-0020).
	PermissionModerateMembers int64 = 1 << 14
	// PermissionViewAuditLog deja ver el registro de auditoría de moderación.
	// chat solo lo usa para saber a quién avisar cuando se registra una
	// entrada nueva.
	PermissionViewAuditLog int64 = 1 << 15
)

// HasPermission indica si el bitmask permissions concede required.
//
// ADMINISTRATOR no se chequea acá: community lo manda ya expandido, así que
// un administrador llega con todos los bits puestos. Repetir esa regla en
// chat sería tener la misma decisión escrita en dos lados, que es justo lo
// que el ADR-0011 evita al dejar el cálculo en un solo servicio.
func HasPermission(permissions, required int64) bool {
	return permissions&required == required
}
