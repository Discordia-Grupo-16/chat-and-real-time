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

// ErrNotMessageAuthor es un usuario que quiso editar un mensaje que existe
// pero escribió otro. Solo el autor edita (CA2 de SCRUM-44).
var ErrNotMessageAuthor = errors.New("user is not the message author")

// CanDelete dice si userID puede borrar msg (SCRUM-45): hace falta ser miembro
// activo con VIEW_CHANNEL, y además ser el autor (CA1) o tener MANAGE_MESSAGES
// (CA2). Borrar lo propio no pide SEND_MESSAGES: retirar lo que uno dijo tiene
// que poder hacerse siempre, aunque lo hayan silenciado.
func CanDelete(msg Message, userID string, member MemberAccess) bool {
	if !member.Active || !HasPermission(member.Permissions, PermissionViewChannel) {
		return false
	}
	return msg.AuthorID == userID || HasPermission(member.Permissions, PermissionManageMessages)
}

// Attachment es un archivo adjunto a un mensaje, ya subido a Cloudinary por
// el cliente antes de enviar el frame (SCRUM-48).
type Attachment struct {
	URL         string
	Filename    string
	ContentType string
}

// Message es un mensaje ya aceptado en un canal: pasó CA2/CA4 (y CA3 cuando
// exista la proyección de SCRUM-137). Es lo que se persiste en la colección
// messages y lo que viaja en chat.message.sent.
type Message struct {
	ID         string
	ChannelID  string
	ServerID   string
	AuthorID   string
	AuthorName string
	Content    string
	CreatedAt  time.Time
	// EditedAt es la última edición, en UTC y truncada a milisegundos como
	// CreatedAt, o nil si nunca se editó. No hay historial: solo la última.
	EditedAt *time.Time
	// DeletedAt es el borrado lógico (SCRUM-45), en UTC, o nil si no está
	// borrado. Solo lo llena MessageStore.Find: el resto de las lecturas no
	// devuelve mensajes borrados.
	DeletedAt       *time.Time
	ClientMessageID string
	Attachments     []Attachment
	// Reactions son las reacciones del mensaje (SCRUM-49), en el orden en que
	// se agregó cada emoji por primera vez. Vacío si no tiene.
	Reactions []Reaction
	// ReactionsVersion sube en 1 con cada cambio de Reactions, en la misma
	// escritura. Es lo que ordena los avisos de reacciones: dos cambios en el
	// mismo milisegundo empatarían por fecha.
	ReactionsVersion int64
	// Mentions son las menciones ya resueltas del mensaje (SCRUM-47). Un
	// mensaje anterior a SCRUM-47 no las tiene: ver NoMentions.
	Mentions Mentions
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
	// Las listas de menciones nunca son nil: el JSON las pide como [] y lo que
	// se lee de Mongo vuelve igual que lo que se creó.
	if m.Mentions.UserIDs == nil {
		m.Mentions.UserIDs = []string{}
	}
	if m.Mentions.RoleIDs == nil {
		m.Mentions.RoleIDs = []string{}
	}
	return m
}
