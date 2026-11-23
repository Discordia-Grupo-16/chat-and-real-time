package bus

import "github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"

// EventNotificationSettingsUpdated lo publica chat cuando un PUT o un DELETE de
// preferencias de notificación cambió algo. Catálogo:
// discordia-docs/arquitectura/eventos.md, nota 17.
const EventNotificationSettingsUpdated = "chat.notification-settings.updated"

// NotificationSettingsUpdated es el `data` de chat.notification-settings.updated:
// el ajuste que cambió, para las otras sesiones de ese usuario. Un DELETE lleva
// el ajuste con level null y muted false.
type NotificationSettingsUpdated struct {
	UserID  string                            `json:"userId"`
	Setting realtime.NotificationSettingEntry `json:"setting"`
}
