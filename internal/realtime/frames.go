package realtime

import "time"

const (
	// FrameTypeMessageSend es el discriminador de MessageSendFrame, el
	// único frame que manda un cliente (protocolo-tiempo-real.md).
	FrameTypeMessageSend = "message.send"

	// FrameTypeMessageAck es el discriminador de MessageAckFrame.
	FrameTypeMessageAck = "message.ack"

	// FrameTypeMessageCreated es el discriminador de MessageCreatedFrame.
	FrameTypeMessageCreated = "message.created"

	// FrameTypeError es el discriminador de ErrorFrame.
	FrameTypeError = "error"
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

// MessageSendFrame es lo único que manda un cliente: el pedido de enviar un
// mensaje a un canal. Su forma es la de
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
