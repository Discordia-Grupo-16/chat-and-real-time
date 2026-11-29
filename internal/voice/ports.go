// Package voice emite los tokens del canal de voz y corta las llamadas de
// quien pierde el acceso (SCRUM-51). El audio no pasa por chat: va directo
// del cliente a LiveKit (ADR-0005).
package voice

import (
	"context"
	"time"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// TokenSigner firma el token de acceso a una sala de LiveKit. Con canPublish
// en false el token deja escuchar pero no publicar (miembro silenciado,
// SCRUM-71).
type TokenSigner interface {
	Sign(userID, roomName string, canPublish bool) (domain.VoiceToken, error)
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

// PublishPermission es el permiso de publicar audio de un participante.
type PublishPermission struct {
	RoomName   string
	Identity   string
	CanPublish bool
	// MutedUntil es hasta cuándo no puede publicar; solo se mira si CanPublish
	// es false.
	MutedUntil *time.Time
}

// RoomAdmin es la API de salas de LiveKit.
type RoomAdmin interface {
	// Evict escribe el motivo en el atributo y después saca al participante.
	// "No encontrado" devuelve nil.
	Evict(ctx context.Context, e Eviction) error
	// SetPublishPermission cambia en caliente si el participante puede
	// publicar y escribe el atributo mutedUntil (SCRUM-71). "No encontrado"
	// devuelve nil: si no está en la sala, no hay nada que cambiar.
	SetPublishPermission(ctx context.Context, p PublishPermission) error
	// DeleteRoom corta a todos los participantes. "No encontrado" devuelve nil.
	DeleteRoom(ctx context.Context, roomName string) error
	// ListParticipants devuelve quién está conectado a la sala, ordenado por
	// JoinedAt. Deja afuera a los DISCONNECTED, y una sala que ya no existe es
	// una lista vacía, no un error (SCRUM-54, W9).
	ListParticipants(ctx context.Context, roomName string) ([]domain.VoiceParticipant, error)
}

// RosterStore guarda la última foto de cada sala de voz, para que cualquier
// instancia pueda decir quién está conectado sin preguntarle a LiveKit
// (SCRUM-54, W6). *repository.VoiceRoomStore la implementa.
type RosterStore interface {
	// Save guarda room solo si su SyncedAt es más nuevo que el guardado.
	// applied es false si ya había una foto más nueva, que no es un error. Una
	// sala vacía se guarda vacía, no se borra (W8).
	Save(ctx context.Context, room domain.VoiceRoom) (applied bool, err error)
	// ByServer devuelve las salas de serverID con al menos un participante.
	ByServer(ctx context.Context, serverID string) ([]domain.VoiceRoom, error)
	// DeleteByChannel borra la foto de un canal borrado.
	DeleteByChannel(ctx context.Context, channelID string) error
}

// ParticipantsPublisher publica el cambio de quién está en una sala al bus
// (chat.voice.participants-changed). *bus.Publisher lo implementa. Recibe el
// dominio y no el struct del evento porque bus importa voice, y al revés sería
// un ciclo.
type ParticipantsPublisher interface {
	PublishVoiceParticipantsChanged(ctx context.Context, room domain.VoiceRoom, correlationID string) error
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
	// ByServer devuelve las sesiones de voz registradas en un servidor.
	ByServer(ctx context.Context, serverID string) ([]domain.VoiceSession, error)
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
