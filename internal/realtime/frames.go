package realtime

import "time"

// FrameTypeMessageCreated es el discriminador de MessageCreatedFrame.
const FrameTypeMessageCreated = "message.created"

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
