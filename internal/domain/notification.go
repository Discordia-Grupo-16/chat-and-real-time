package domain

import (
	"errors"
	"time"
)

// NotificationLevel es qué genera una notificación destacada en un canal
// (SCRUM-78): todos los mensajes, solo las menciones al usuario, o nada.
type NotificationLevel string

const (
	// NotificationAll destaca cualquier mensaje nuevo de otro usuario.
	NotificationAll NotificationLevel = "all"
	// NotificationMentions destaca solo las menciones al usuario.
	NotificationMentions NotificationLevel = "mentions"
	// NotificationNone no destaca nada. Un mensaje sigue contando como no leído.
	NotificationNone NotificationLevel = "none"

	// DefaultNotificationLevel rige cuando ni el canal ni el servidor eligieron
	// nada.
	DefaultNotificationLevel = NotificationMentions
)

// ErrInvalidNotificationLevel es un nivel que no es all, mentions ni none.
var ErrInvalidNotificationLevel = errors.New("domain: invalid notification level")

// ParseNotificationLevel valida un nivel que vino de afuera. Es estricto: no
// normaliza mayúsculas, porque el contrato define los tres valores en minúscula
// y aceptar otros haría que dos clientes guarden lo mismo de formas distintas.
func ParseNotificationLevel(s string) (NotificationLevel, error) {
	level := NotificationLevel(s)
	switch level {
	case NotificationAll, NotificationMentions, NotificationNone:
		return level, nil
	default:
		return "", ErrInvalidNotificationLevel
	}
}

// NotificationScope es a qué se aplica un ajuste de notificación.
type NotificationScope string

const (
	// ScopeServer es el ajuste de un servidor entero.
	ScopeServer NotificationScope = "server"
	// ScopeChannel es el ajuste de un canal, que gana sobre el del servidor.
	ScopeChannel NotificationScope = "channel"
)

// NotificationSetting es el ajuste de notificación de un usuario para un
// servidor o un canal (SCRUM-77 y SCRUM-78). Es estado de chat y no se
// proyecta de ningún otro servicio.
//
// Muted va aparte de Level por lo que piden los CA: silenciar el servidor apaga
// todos sus canales aunque alguno tenga nivel propio (CA2 de SCRUM-77), mientras
// que entre niveles gana el del canal (CA2 de SCRUM-78). Y reactivar devuelve
// el nivel que el usuario había elegido en vez de borrarlo (CA3 de SCRUM-77).
type NotificationSetting struct {
	UserID    string
	ScopeType NotificationScope
	// ScopeID es el serverId o el channelId, según ScopeType.
	ScopeID string
	// ServerID es el servidor del ajuste; si ScopeType es server, es igual a
	// ScopeID.
	ServerID string
	// Level nil hereda: el canal, del servidor; el servidor, del valor por
	// defecto.
	Level     *NotificationLevel
	Muted     bool
	UpdatedAt time.Time
}

// ResolveNotificationLevel devuelve el nivel que rige en un canal, dados el
// ajuste de su servidor y el del propio canal (cualquiera puede ser nil si el
// usuario no guardó nada):
//
//  1. si el servidor o el canal están silenciados, none;
//  2. si no, el nivel del canal; si hereda, el del servidor; si también hereda,
//     el valor por defecto.
//
// Es la única copia de esta regla: la resuelve chat y el cliente solo decide
// qué se destaca a partir del resultado.
func ResolveNotificationLevel(server, channel *NotificationSetting) NotificationLevel {
	if (server != nil && server.Muted) || (channel != nil && channel.Muted) {
		return NotificationNone
	}
	if channel != nil && channel.Level != nil {
		return *channel.Level
	}
	if server != nil && server.Level != nil {
		return *server.Level
	}
	return DefaultNotificationLevel
}
