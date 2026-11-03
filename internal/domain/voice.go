package domain

import (
	"errors"
	"time"
)

// ChannelTypeVoice es el tipo de un canal de voz en la proyección.
const ChannelTypeVoice = "voice"

// VoiceDisconnectReason es el valor del atributo "disconnectReason" que chat
// escribe en el participante de LiveKit antes de sacarlo (SCRUM-51). El
// cliente lo lee para explicarle al usuario por qué salió de la llamada. El
// cero ("") es "sin motivo" y nunca se escribe.
type VoiceDisconnectReason string

// Motivos de una salida forzada, en el orden del contrato de chat.yaml.
const (
	VoiceDisconnectReasonOtherDevice        VoiceDisconnectReason = "other_device"
	VoiceDisconnectReasonLeftServer         VoiceDisconnectReason = "left_server"
	VoiceDisconnectReasonKicked             VoiceDisconnectReason = "kicked"
	VoiceDisconnectReasonBanned             VoiceDisconnectReason = "banned"
	VoiceDisconnectReasonSuspended          VoiceDisconnectReason = "suspended"
	VoiceDisconnectReasonPermissionsRevoked VoiceDisconnectReason = "permissions_revoked"
	// VoiceDisconnectReasonChannelDeleted no se escribe como atributo: al
	// borrar la sala, el cliente recibe ROOM_DELETED de LiveKit y lo deduce
	// de ahí.
	VoiceDisconnectReasonChannelDeleted VoiceDisconnectReason = "channel_deleted"
)

// VoiceDisconnectReasonAttribute es el nombre del atributo del participante
// de LiveKit donde chat escribe el VoiceDisconnectReason.
const VoiceDisconnectReasonAttribute = "disconnectReason"

// VoiceSession es la última sala firmada para un usuario: una por usuario,
// así unirse a otro canal o desde otro dispositivo lo saca de la anterior.
type VoiceSession struct {
	UserID    string
	ChannelID string
	ServerID  string
	JoinedAt  time.Time // UTC, momento de la firma
}

// VoiceParticipant is someone connected to a voice room. UserID is the LiveKit
// identity, which the token signer sets to the userId (SCRUM-51). It carries no
// mute or speaking state: those belong to the call (SCRUM-54, W15).
type VoiceParticipant struct {
	UserID   string
	JoinedAt time.Time // UTC, as reported by LiveKit
}

// VoiceRoom is the last snapshot chat saved of who is in a voice channel's room.
// The room name is the ChannelID.
type VoiceRoom struct {
	ChannelID    string
	ServerID     string
	Participants []VoiceParticipant // ordered by JoinedAt; empty when the room is empty
	// SyncedAt is taken before reading the room from LiveKit, and it is the
	// watermark that keeps an older snapshot from overwriting a newer one
	// (SCRUM-54, W7).
	SyncedAt time.Time
}

// VoiceToken es lo que se le devuelve al cliente para conectarse a la sala.
type VoiceToken struct {
	Token     string
	URL       string    // URL pública wss:// de LiveKit
	RoomName  string    // igual al channelId
	ExpiresAt time.Time // UTC
}

var (
	// ErrNotVoiceChannel es un canal que existe pero no es de voz.
	ErrNotVoiceChannel = errors.New("domain: channel is not a voice channel")
	// ErrVoiceUnavailable es un entorno sin la configuración de LiveKit.
	ErrVoiceUnavailable = errors.New("domain: voice is not configured")
)
