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
)

// Códigos de ErrorFrame.error.code, del contrato en openapi.yaml.
// EMPTY_MESSAGE y MESSAGE_TOO_LONG los emite la validación de SCRUM-136;
// CHANNEL_NOT_FOUND y FORBIDDEN, la proyección de autorización de
// SCRUM-137; INTERNAL_ERROR, una falla leyendo o escribiendo en Mongo.
const (
	ErrorCodeChannelNotFound = "CHANNEL_NOT_FOUND"
	ErrorCodeForbidden       = "FORBIDDEN"
	ErrorCodeEmptyMessage    = "EMPTY_MESSAGE"
	ErrorCodeMessageTooLong  = "MESSAGE_TOO_LONG"
	ErrorCodeInternal        = "INTERNAL_ERROR"
)

// MessageSendFrame es el pedido de un cliente de enviar un mensaje a un canal. Su forma es la de
// `components/schemas/MessageSendFrame` en openapi.yaml.
type MessageSendFrame struct {
	Type            string `json:"type"`
	ChannelID       string `json:"channelId"`
	Content         string `json:"content"`
	ClientMessageID string `json:"clientMessageId"`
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
}

// MessageCreatedFrame es el frame que se empuja a cada cliente suscripto a
// un canal cuando una instancia recibe chat.message.sent del bus. Su forma
// es la de `components/schemas/MessageCreatedFrame` en openapi.yaml: el
// payload del evento más el discriminador `type`.
type MessageCreatedFrame struct {
	Type            string    `json:"type"`
	MessageID       string    `json:"messageId"`
	ChannelID       string    `json:"channelId"`
	ServerID        string    `json:"serverId"`
	AuthorID        string    `json:"authorId"`
	Content         string    `json:"content"`
	CreatedAt       time.Time `json:"createdAt"`
	ClientMessageID string    `json:"clientMessageId"`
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
