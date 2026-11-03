package domain

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

var ErrAfterAnchorNotFound = errors.New("after anchor not found in channel")
var ErrBeforeAnchorNotFound = errors.New("before anchor not found in channel")

// ErrMessageNotFound es un mensaje que no existe en el canal pedido. Un
// mensaje de otro canal cuenta como inexistente: el id solo se resuelve dentro
// del canal contra el que se autorizó.
var ErrMessageNotFound = errors.New("message not found in channel")

// Message es un mensaje ya aceptado en un canal: pasó CA2/CA4 (y CA3 cuando
// exista la proyección de SCRUM-137). Es lo que se persiste en la colección
// messages y lo que viaja en chat.message.sent.
type Message struct {
	ID              string
	ChannelID       string
	ServerID        string
	AuthorID        string
	Content         string
	CreatedAt       time.Time
	ClientMessageID string
}

// NewMessage completa sobre m los campos que asigna el servidor —ID (UUID
// v4) y CreatedAt—; m trae lo que vino del cliente y del gateway.
//
// CreatedAt va en UTC y truncado a milisegundos porque esa es la precisión
// con la que Mongo guarda un date. Sin truncar, el ack de un envío nuevo
// llevaría nanosegundos y el de su reenvío (leído de Mongo) no, y el
// protocolo pide que los dos lleven el mismo createdAt.
func NewMessage(m Message, now time.Time) Message {
	m.ID = uuid.NewString()
	m.CreatedAt = now.UTC().Truncate(time.Millisecond)
	return m
}
