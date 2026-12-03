package domain

import (
	"errors"
	"time"
)

// ChannelTypeVoice es el tipo de un canal de voz en la proyección.
const ChannelTypeVoice = "voice"

// ChannelTypeText es el tipo de un canal de texto en la proyección.
const ChannelTypeText = "text"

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

// VoiceMutedUntilAttribute es el nombre del atributo del participante de
// LiveKit donde chat escribe hasta cuándo está silenciado (RFC 3339 en UTC), o
// vacío si puede publicar (SCRUM-71). Volver a silenciar a alguien ya
// silenciado cambia el atributo aunque el permiso siga en false, y eso es lo
// que le avisa al cliente.
const VoiceMutedUntilAttribute = "mutedUntil"

// VoicePublishState es si un miembro puede publicar audio en la sala ahora,
// según su silencio de moderación (SCRUM-71).
type VoicePublishState struct {
	CanPublish bool
	// MutedUntil es hasta cuándo sigue silenciado, en UTC; nil si puede publicar.
	MutedUntil *time.Time
	// RemainingSeconds es el techo de lo que falta para poder publicar, 0 si
	// ya puede. Lo calcula el servidor para que el cliente no use su reloj.
	RemainingSeconds int
}

// VoiceSession es la última sala firmada para un usuario: una por usuario,
// así unirse a otro canal o desde otro dispositivo lo saca de la anterior.
type VoiceSession struct {
	UserID    string
	ChannelID string
	ServerID  string
	JoinedAt  time.Time // UTC, momento de la firma
}

// VoiceParticipant es alguien conectado a una sala de voz. UserID es la
// identidad en LiveKit, que el firmante de tokens fija igual al userId
// (SCRUM-51). No lleva mute ni "está hablando": son estados de la llamada
// (SCRUM-54, W15).
type VoiceParticipant struct {
	UserID   string
	JoinedAt time.Time // UTC, según LiveKit
}

// VoiceRoom es la última foto que chat guardó de quién está en la sala de un
// canal de voz. El nombre de la sala es el ChannelID.
type VoiceRoom struct {
	ChannelID    string
	ServerID     string
	Participants []VoiceParticipant // ordenados por JoinedAt; vacío si la sala está vacía
	// SyncedAt se toma antes de leer la sala a LiveKit y es la marca de agua
	// que evita que una foto más vieja pise a una más nueva (SCRUM-54, W7).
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
