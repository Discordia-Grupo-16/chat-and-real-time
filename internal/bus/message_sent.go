package bus

import "time"

const (
	// EventMessageSent es el eventType (y la routing key) de un mensaje ya
	// persistido. Catálogo: discordia-docs/arquitectura/eventos.md.
	EventMessageSent = "chat.message.sent"

	// Producer es el valor del campo `producer` de los eventos de este
	// servicio.
	Producer = "chat"
)

// Attachment es un adjunto en el payload de chat.message.sent (SCRUM-48).
type Attachment struct {
	URL         string `json:"url"`
	Filename    string `json:"filename"`
	ContentType string `json:"contentType"`
}

// MessageSent es el `data` de chat.message.sent. Coincide campo a campo con
// el catálogo de eventos y con MessageCreatedFrame, que es lo que ven los
// clientes.
type MessageSent struct {
	MessageID       string       `json:"messageId"`
	ChannelID       string       `json:"channelId"`
	ServerID        string       `json:"serverId"`
	AuthorID        string       `json:"authorId"`
	Content         string       `json:"content"`
	CreatedAt       time.Time    `json:"createdAt"`
	ClientMessageID string       `json:"clientMessageId"`
	Attachments     []Attachment `json:"attachments,omitempty"`
}
