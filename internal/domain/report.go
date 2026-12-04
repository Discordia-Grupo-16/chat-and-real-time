package domain

import "time"

// SnapshotStatus dice si la copia de un mensaje reportado tiene contenido.
type SnapshotStatus string

const (
	// SnapshotCaptured es una copia con autor y contenido.
	SnapshotCaptured SnapshotStatus = "captured"
	// SnapshotInvalid es una copia sin autor ni contenido: el mensaje no
	// existía, era de otro canal o lo había escrito quien reporta.
	SnapshotInvalid SnapshotStatus = "invalid"
)

// Motivos internos de una copia inválida. Solo van al log: el moderador ve
// "Mensaje no encontrado" en cualquiera de los casos.
const (
	SnapshotInvalidNotFound   = "not-found"
	SnapshotInvalidOwnMessage = "own-message"
)

// ReportSnapshot es el mensaje reportado tal como lo tenía chat cuando
// procesó el reporte (ADR-0021). El reporte vive en community; la copia vive
// acá porque el mensaje es de chat. Una por reporte.
//
// Una copia inválida no lleva autor, contenido, adjuntos ni fechas del mensaje.
type ReportSnapshot struct {
	ReportID      string
	ServerID      string
	ChannelID     string
	MessageID     string
	Status        SnapshotStatus
	InvalidReason string // "" en una capturada; SnapshotInvalidNotFound u OwnMessage
	AuthorID      string // "" en una inválida
	Content       string // "" en una inválida
	// Attachments son las referencias a los adjuntos del mensaje (la URL de
	// Cloudinary, el nombre y el tipo): los archivos no se copian. nil si no
	// tenía, o en una inválida.
	Attachments []Attachment
	CreatedAt   *time.Time // nil en una inválida
	EditedAt    *time.Time // nil si no estaba editado al copiarlo, o inválida
	DeletedAt   *time.Time // nil si no estaba borrado al copiarlo, o inválida
	CapturedAt  time.Time
}
