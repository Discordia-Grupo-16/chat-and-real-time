// Package voice emite los tokens del canal de voz y corta las llamadas de
// quien pierde el acceso (SCRUM-51). El audio no pasa por chat: va directo
// del cliente a LiveKit (ADR-0005).
package voice

import (
	"context"
	"time"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// TokenSigner firma el token de acceso a una sala de LiveKit.
type TokenSigner interface {
	Sign(userID, roomName string) (domain.VoiceToken, error)
}

// Eviction es una salida forzada de una sala.
type Eviction struct {
	RoomName string
	Identity string
	Reason   domain.VoiceDisconnectReason
	// RevokeBefore es el corte de revocación del token en LiveKit Cloud:
	// los tokens emitidos antes dejan de servir.
	RevokeBefore time.Time
}

// RoomAdmin es la API de salas de LiveKit.
type RoomAdmin interface {
	// Evict escribe el motivo en el atributo y después saca al participante.
	// "No encontrado" devuelve nil.
	Evict(ctx context.Context, e Eviction) error
	// DeleteRoom corta a todos los participantes. "No encontrado" devuelve nil.
	DeleteRoom(ctx context.Context, roomName string) error
	// ListParticipants returns who is connected to the room, ordered by
	// JoinedAt. Participants that are already DISCONNECTED are left out, and a
	// room that no longer exists is an empty list, not an error (SCRUM-54, W9).
	ListParticipants(ctx context.Context, roomName string) ([]domain.VoiceParticipant, error)
}

// RosterStore keeps the last snapshot of each voice room, so that any instance
// can answer who is connected without asking LiveKit (SCRUM-54, W6).
// *repository.VoiceRoomStore implements it.
type RosterStore interface {
	// Save stores room only if its SyncedAt is newer than the one already
	// stored. applied is false when a newer snapshot was already there, which
	// is not an error. An empty room is stored as empty, not deleted (W8).
	Save(ctx context.Context, room domain.VoiceRoom) (applied bool, err error)
	// ByServer returns the rooms of serverID that have at least one participant.
	ByServer(ctx context.Context, serverID string) ([]domain.VoiceRoom, error)
	// DeleteByChannel deletes the snapshot of a deleted channel.
	DeleteByChannel(ctx context.Context, channelID string) error
}

// SessionSwapper registra la sala nueva de un usuario.
type SessionSwapper interface {
	// Swap guarda s y devuelve la sesión anterior del usuario, o nil si no
	// había. Atómica.
	Swap(ctx context.Context, s domain.VoiceSession) (previous *domain.VoiceSession, err error)
}

// SessionTracker lee y limpia sesiones para los cortes por pérdida de acceso.
type SessionTracker interface {
	// Get devuelve nil si el usuario no tiene sesión.
	Get(ctx context.Context, userID string) (*domain.VoiceSession, error)
	// DeleteIfUnchanged borra la sesión solo si sigue siendo la misma sala y
	// el mismo JoinedAt.
	DeleteIfUnchanged(ctx context.Context, s domain.VoiceSession) error
	// DeleteByChannel borra las sesiones de un canal borrado.
	DeleteByChannel(ctx context.Context, channelID string) error
}

// SessionStore guarda la última sala firmada de cada usuario.
// *repository.VoiceSessionStore la implementa.
type SessionStore interface {
	SessionSwapper
	SessionTracker
}
