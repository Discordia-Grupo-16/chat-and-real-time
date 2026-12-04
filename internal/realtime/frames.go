package realtime

import "time"

const (
	// FrameTypeMessageSend es el discriminador de MessageSendFrame
	// (protocolo-tiempo-real.md).
	FrameTypeMessageSend = "message.send"

	// FrameTypeMessageAck es el discriminador de MessageAckFrame.
	FrameTypeMessageAck = "message.ack"

	// FrameTypeMessageCreated es el discriminador de MessageCreatedFrame.
	FrameTypeMessageCreated = "message.created"

	// FrameTypeMention es el discriminador de MentionFrame (SCRUM-47).
	FrameTypeMention = "mention"

	// FrameTypeMessageUpdated es el discriminador de MessageUpdatedFrame.
	FrameTypeMessageUpdated = "message.updated"

	// FrameTypeMessageDeleted es el discriminador de MessageDeletedFrame.
	FrameTypeMessageDeleted = "message.deleted"

	// FrameTypeMessageReactions es el discriminador de MessageReactionsFrame.
	FrameTypeMessageReactions = "message.reactions"

	// FrameTypeError es el discriminador de ErrorFrame.
	FrameTypeError = "error"

	// FrameTypeInvalidate es el discriminador de InvalidateFrame.
	FrameTypeInvalidate = "invalidate"

	// FrameTypeReadStateUpdated es el discriminador de ReadStateUpdatedFrame.
	FrameTypeReadStateUpdated = "read-state.updated"

	// FrameTypeNotificationSettingsUpdated es el discriminador de
	// NotificationSettingsUpdatedFrame.
	FrameTypeNotificationSettingsUpdated = "notification-settings.updated"
)

// Recursos de InvalidateFrame.Resources (ADR-0017): lo que el cliente tiene
// que volver a pedir por HTTP. Es un conjunto abierto: el cliente ignora los
// que no conoce, así que sumar uno no rompe a un cliente viejo.
const (
	// ResourceServers es la lista de servidores del usuario.
	ResourceServers = "servers"

	// ResourceServer es el servidor en sí (nombre, ícono, dueño).
	ResourceServer = "server"

	// ResourceChannels es la lista de canales de un servidor.
	ResourceChannels = "channels"

	// ResourcePermissions son los permisos efectivos del usuario en un
	// servidor.
	ResourcePermissions = "permissions"

	// ResourceMembers es la lista de miembros de un servidor.
	ResourceMembers = "members"

	// ResourceBans es la lista de baneos de un servidor.
	ResourceBans = "bans"

	// ResourceProfile es el perfil del propio usuario.
	ResourceProfile = "profile"

	// ResourceOwnershipTransfers son las transferencias de propiedad
	// pendientes que tiene el usuario como destinatario.
	ResourceOwnershipTransfers = "ownershipTransfers"

	// ResourceRoles es la lista de roles de un servidor (SCRUM-64).
	ResourceRoles = "roles"

	// ResourceReports son los reportes pendientes de un servidor y su
	// contador. Solo les llega a sus moderadores (ADR-0021).
	ResourceReports = "reports"

	// ResourceAuditLog es el registro de auditoría de moderación de un
	// servidor. Solo les llega a quienes tienen VIEW_AUDIT_LOG.
	ResourceAuditLog = "auditLog"
	// ResourceIncidents es la lista de incidentes de identity.
	ResourceIncidents = "incidents"
)

// Códigos de ErrorFrame.error.code, del contrato en openapi.yaml.
// EMPTY_MESSAGE y MESSAGE_TOO_LONG los emite la validación de SCRUM-136;
// CHANNEL_NOT_FOUND y FORBIDDEN, la proyección de autorización de
// SCRUM-137; BANNED_WORD, la moderación del servidor; INTERNAL_ERROR, una
// falla leyendo o escribiendo en Mongo.
const (
	ErrorCodeChannelNotFound             = "CHANNEL_NOT_FOUND"
	ErrorCodeForbidden                   = "FORBIDDEN"
	ErrorCodeMuted                       = "MUTED" // silenciado por un moderador (SCRUM-71)
	ErrorCodeEmptyMessage                = "EMPTY_MESSAGE"
	ErrorCodeMessageTooLong              = "MESSAGE_TOO_LONG"
	ErrorCodeBannedWord                  = "BANNED_WORD"
	ErrorCodeInternal                    = "INTERNAL_ERROR"
	ErrorCodeUnsupportedAttachmentFormat = "UNSUPPORTED_ATTACHMENT_FORMAT"
	// ErrorCodeTooManyMentions es un mensaje con más de 20 usuarios o 5 roles
	// distintos mencionados (SCRUM-47).
	ErrorCodeTooManyMentions = "TOO_MANY_MENTIONS"
)

// AttachmentFrame es un archivo adjunto en un frame WebSocket. El cliente lo
// construye con la URL devuelta por POST /files/upload en community (SCRUM-48).
type AttachmentFrame struct {
	URL         string `json:"url"`
	Filename    string `json:"filename"`
	ContentType string `json:"contentType"`
}

// Mentions son las menciones ya resueltas de un mensaje (SCRUM-47), en la forma
// de `components/schemas/Mentions` del contrato. Las dos listas viajan siempre,
// vacías si no hay: nunca null.
type Mentions struct {
	UserIDs  []string `json:"userIds"`
	RoleIDs  []string `json:"roleIds"`
	Everyone bool     `json:"everyone"`
}

// MessageSendFrame es el pedido de un cliente de enviar un mensaje a un canal. Su forma es la de
// `components/schemas/MessageSendFrame` en openapi.yaml.
type MessageSendFrame struct {
	Type            string            `json:"type"`
	ChannelID       string            `json:"channelId"`
	Content         string            `json:"content"`
	ClientMessageID string            `json:"clientMessageId"`
	Attachments     []AttachmentFrame `json:"attachments,omitempty"`
}

// MessageAckFrame le confirma al emisor, y solo a él, que su mensaje ya está
// persistido, antes de que vuelva por el bus. Resuelve el "enviando" de la
// UI; lo que pinta el mensaje es MessageCreatedFrame. Forma:
// `components/schemas/MessageAckFrame` en openapi.yaml.
type MessageAckFrame struct {
	Type            string    `json:"type"`
	ClientMessageID string    `json:"clientMessageId"`
	MessageID       string    `json:"messageId"`
	CreatedAt       time.Time `json:"createdAt"`
	// Mentions son las menciones que quedaron guardadas (SCRUM-47). El emisor
	// ve así qué marcas se resolvieron y cuáles quedaron como texto.
	Mentions Mentions `json:"mentions"`
}

// MessageCreatedFrame es el frame que se empuja a cada cliente suscripto a
// un canal cuando una instancia recibe chat.message.sent del bus. Su forma
// es la de `components/schemas/MessageCreatedFrame` en openapi.yaml: el
// payload del evento más el discriminador `type`.
type MessageCreatedFrame struct {
	Type            string            `json:"type"`
	MessageID       string            `json:"messageId"`
	ChannelID       string            `json:"channelId"`
	ServerID        string            `json:"serverId"`
	AuthorID        string            `json:"authorId"`
	Content         string            `json:"content"`
	CreatedAt       time.Time         `json:"createdAt"`
	ClientMessageID string            `json:"clientMessageId"`
	Attachments     []AttachmentFrame `json:"attachments,omitempty"`
	// Mentions son las menciones que quedaron guardadas (SCRUM-47). El cliente
	// resalta con ellas el mensaje; el aviso es el MentionFrame, aparte.
	Mentions Mentions `json:"mentions"`
}

// MentionFrame es la "notificación destacada" en vivo de una mención
// (SCRUM-47). Se empuja a cada usuario mencionado, o por servidor si el mensaje
// usa @everyone, cuando una instancia recibe chat.message.sent del bus. No lo
// genera una edición. No lleva el contenido: el cliente ya tiene el mensaje por
// el message.created, que sale antes. Su forma es la de
// `components/schemas/MentionFrame` de openapi.yaml.
type MentionFrame struct {
	Type      string    `json:"type"`
	MessageID string    `json:"messageId"`
	ChannelID string    `json:"channelId"`
	ServerID  string    `json:"serverId"`
	AuthorID  string    `json:"authorId"`
	CreatedAt time.Time `json:"createdAt"`
}

// MessageUpdatedFrame es el frame que se empuja a cada cliente suscripto al
// servidor cuando se edita un mensaje (SCRUM-44). Lleva el contenido nuevo y
// no es un invalidate, porque el mensaje es de chat (ADR-0017). Su forma es la
// de `components/schemas/MessageUpdatedFrame` en openapi.yaml: el payload de
// chat.message.updated más el discriminador `type`.
type MessageUpdatedFrame struct {
	Type      string    `json:"type"`
	MessageID string    `json:"messageId"`
	ChannelID string    `json:"channelId"`
	ServerID  string    `json:"serverId"`
	AuthorID  string    `json:"authorId"`
	Content   string    `json:"content"`
	EditedAt  time.Time `json:"editedAt"`
	// Mentions son las menciones recalculadas con el contenido nuevo
	// (SCRUM-47). Editar no avisa: no hay MentionFrame.
	Mentions Mentions `json:"mentions"`
}

// MessageDeletedFrame es el frame que se empuja a cada cliente suscripto al
// servidor cuando se borra un mensaje (SCRUM-45). No lleva contenido: el
// mensaje borrado no vuelve a salir de chat. Su forma es la de
// `components/schemas/MessageDeletedFrame` en openapi.yaml: el payload de
// chat.message.deleted más el discriminador `type`.
type MessageDeletedFrame struct {
	Type      string    `json:"type"`
	MessageID string    `json:"messageId"`
	ChannelID string    `json:"channelId"`
	ServerID  string    `json:"serverId"`
	DeletedAt time.Time `json:"deletedAt"`
}

// Reaction es un emoji y quiénes reaccionaron con él, en la forma de
// `components/schemas/Reaction` de openapi.yaml. Es la misma en el frame, en el
// evento y en las respuestas HTTP.
type Reaction struct {
	Emoji   string   `json:"emoji"`
	UserIDs []string `json:"userIds"`
}

// MessageReactionsFrame es el frame que se empuja a cada cliente suscripto al
// servidor cuando cambian las reacciones de un mensaje (SCRUM-49). Lleva la
// lista completa y no un delta, y el cliente lo aplica solo si su
// ReactionsVersion es mayor que la que ya tiene. Su forma es la de
// `components/schemas/MessageReactionsFrame` en openapi.yaml: el payload de
// chat.message.reactions-updated más el discriminador `type`.
type MessageReactionsFrame struct {
	Type             string     `json:"type"`
	MessageID        string     `json:"messageId"`
	ChannelID        string     `json:"channelId"`
	ServerID         string     `json:"serverId"`
	Reactions        []Reaction `json:"reactions"`
	ReactionsVersion int64      `json:"reactionsVersion"`
}

// InvalidateFrame avisa que algo que el cliente tiene cargado quedó viejo. No
// lleva el dato nuevo: el cliente lo vuelve a pedir por HTTP a quien es su
// fuente (community, identity), así chat no copia datos de otros servicios y
// un aviso repetido o desordenado solo provoca una relectura (ADR-0017). Forma:
// `components/schemas/InvalidateFrame` en openapi.yaml.
type InvalidateFrame struct {
	Type string `json:"type"`
	// ServerID es el servidor al que se refieren los recursos. Puede faltar
	// con ResourceServers y ResourceProfile; server.suspended envía "".
	ServerID  string   `json:"serverId,omitempty"`
	Resources []string `json:"resources"`
	// UserID es de quién cambió el perfil. Solo va cuando un perfil es la
	// causa, para que el cliente descarte el que tiene guardado de esa persona.
	UserID string `json:"userId,omitempty"`
}

// ReadStateEntry es hasta qué mensaje leyó un usuario un canal. LastReadAt es
// el createdAt de ese mensaje, no la hora en que se marcó: junto con el id es
// la tupla que ordena los avances, y el cliente la necesita para no retroceder.
type ReadStateEntry struct {
	ChannelID         string    `json:"channelId"`
	ServerID          string    `json:"serverId"`
	LastReadMessageID string    `json:"lastReadMessageId"`
	LastReadAt        time.Time `json:"lastReadAt"`
}

// ReadStateUpdatedFrame le cuenta a las sesiones de un usuario hasta dónde
// leyó desde otra. A diferencia de InvalidateFrame lleva el dato, porque el
// estado de lectura es de chat y no hay otra fuente a la que volver a pedirlo
// (ADR-0017). Forma: `components/schemas/ReadStateUpdatedFrame` en openapi.yaml.
type ReadStateUpdatedFrame struct {
	Type   string           `json:"type"`
	UserID string           `json:"userId"`
	States []ReadStateEntry `json:"states"`
}

// FrameTypePresenceActivity es el discriminador de PresenceActivityFrame.
const FrameTypePresenceActivity = "presence.activity"

// PresenceActivityFrame lo manda un cliente para avisar que quedó inactivo o
// que volvió (SCRUM-27). Vale para la conexión que lo manda. Forma:
// `components/schemas/PresenceActivityFrame` en openapi.yaml.
type PresenceActivityFrame struct {
	Type string `json:"type"`
	// Idle es un puntero para distinguir un false de un campo que falta.
	Idle *bool `json:"idle"`
}

// FrameTypePresence es el discriminador de PresenceFrame.
const FrameTypePresence = "presence"

// PresenceFrame cuenta que cambió el estado de actividad de un usuario
// (SCRUM-27). Lleva el dato y no es un invalidate, porque la presencia es de
// chat (ADR-0017). El cliente lo aplica solo si UpdatedAt es más nuevo que el
// que ya tiene. Forma: `components/schemas/PresenceFrame` en openapi.yaml.
type PresenceFrame struct {
	Type      string    `json:"type"`
	UserID    string    `json:"userId"`
	Status    string    `json:"status"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// NotificationSettingEntry es un ajuste de notificación de un usuario (SCRUM-77
// y SCRUM-78): lo que devuelven el GET y los PUT, y lo que lleva el relevo a
// las otras sesiones. Forma: `components/schemas/NotificationSetting` en
// openapi.yaml.
//
// Level es nil cuando hereda, y sale como null: el cliente distingue "hereda"
// de "no hay ajuste". Un DELETE llega como un ajuste con level null y muted
// false, que equivale al valor por defecto.
type NotificationSettingEntry struct {
	ScopeType string    `json:"scopeType"`
	ScopeID   string    `json:"scopeId"`
	ServerID  string    `json:"serverId"`
	Level     *string   `json:"level"`
	Muted     bool      `json:"muted"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// NotificationSettingsUpdatedFrame le cuenta a las sesiones de un usuario que
// cambió uno de sus ajustes de notificación desde otra (SCRUM-78). Como
// ReadStateUpdatedFrame lleva el dato y no es un invalidate: los ajustes son de
// chat y no hay otra fuente a la que volver a pedirlos (ADR-0017). Forma:
// `components/schemas/NotificationSettingsUpdatedFrame` en openapi.yaml.
//
// UserID no viaja: el hub lo usa para elegir a quién se lo manda, y el cliente
// ya sabe quién es.
type NotificationSettingsUpdatedFrame struct {
	Type    string                   `json:"type"`
	UserID  string                   `json:"-"`
	Setting NotificationSettingEntry `json:"setting"`
}

// ErrorFrame es el rechazo de un MessageSendFrame, siempre al mismo socket
// que lo mandó y siempre síncrono (nunca pasa por el bus). Forma:
// `components/schemas/ErrorFrame` en openapi.yaml.
type ErrorFrame struct {
	Type  string      `json:"type"`
	Error ErrorDetail `json:"error"`
}

// ErrorDetail es el cuerpo de ErrorFrame.error.
type ErrorDetail struct {
	Code          string        `json:"code"`
	Message       string        `json:"message"`
	CorrelationID string        `json:"correlationId"`
	Details       *ErrorDetails `json:"details,omitempty"`
}

// ErrorDetails son los datos adicionales según el código. Hoy solo lo usa
// MESSAGE_TOO_LONG, con el límite real configurado en el servidor.
type ErrorDetails struct {
	MaxLength int `json:"maxLength,omitempty"`
}

// FrameTypeVoiceParticipantsUpdated es el discriminador de
// VoiceParticipantsUpdatedFrame (SCRUM-54).
const FrameTypeVoiceParticipantsUpdated = "voice-participants.updated"

// VoiceParticipant es un usuario conectado a la sala de voz de un canal. Su
// forma es la de `components/schemas/VoiceParticipant` en openapi.yaml. No
// lleva mute ni "está hablando": son estados de la llamada y se ven estando
// adentro.
type VoiceParticipant struct {
	UserID   string    `json:"userId"`
	JoinedAt time.Time `json:"joinedAt"`
}

// VoiceParticipantsUpdatedFrame se empuja a las conexiones suscriptas a un
// servidor cuando una instancia recibe chat.voice.participants-changed del
// bus. Lleva la lista completa y no un delta; Participants vacío significa
// que el canal quedó vacío. El cliente lo aplica solo si SyncedAt es mayor
// que el que ya tiene para ese canal. Forma:
// `components/schemas/VoiceParticipantsUpdatedFrame` en openapi.yaml.
type VoiceParticipantsUpdatedFrame struct {
	Type         string             `json:"type"`
	ServerID     string             `json:"serverId"`
	ChannelID    string             `json:"channelId"`
	Participants []VoiceParticipant `json:"participants"`
	SyncedAt     time.Time          `json:"syncedAt"`
}
