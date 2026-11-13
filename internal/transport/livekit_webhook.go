package transport

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/google/uuid"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/webhook"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/problem"
)

// maxWebhookBodyBytes acota el body del webhook. La ruta es pública en el
// gateway, y la firma se verifica después de leer el body entero.
const maxWebhookBodyBytes = 1 << 20

// RoomSyncer es lo que el handler del webhook necesita del servicio de voz.
// *voice.Service lo implementa.
type RoomSyncer interface {
	SyncRoom(ctx context.Context, roomName, correlationID string) error
}

// roomChangeEvents son los eventos de LiveKit que cambian quién está en una
// sala y por eso disparan la relectura (SCRUM-54, W5). track_* y room_started
// no cambian la lista.
var roomChangeEvents = map[string]struct{}{
	webhook.EventParticipantJoined:            {},
	webhook.EventParticipantLeft:              {},
	webhook.EventParticipantConnectionAborted: {},
	webhook.EventRoomFinished:                 {},
}

// LiveKitWebhook atiende POST /webhooks/livekit: los avisos de LiveKit sobre
// las salas de voz (SCRUM-54).
//
// El webhook solo dispara (W1): el contenido del evento no se usa para saber
// quién está en la sala, solo el nombre de la sala y el tipo. Por eso se relee
// la sala entera.
//
// La ruta es pública en el gateway; la autenticación es la firma. El header
// Authorization trae un JWT firmado con el secret de LiveKit que incluye el
// sha256 del body (W2), así que nada entre LiveKit y chat puede tocar el body.
//
// Respuestas (W4): firma inválida, 401; evento que no interesa o sala que no
// es un canal de voz conocido, 200; falla de LiveKit, de Mongo o del bus, 500,
// para que LiveKit reintente.
//
// X-Correlation-Id viaja hasta el servicio para los logs; si falta, se genera
// uno, como en el token de voz.
func LiveKitWebhook(syncer RoomSyncer, keys auth.KeyProvider, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		correlationID := r.Header.Get("X-Correlation-Id")
		if correlationID == "" {
			correlationID = uuid.NewString()
		}

		r.Body = http.MaxBytesReader(w, r.Body, maxWebhookBodyBytes)
		event, err := webhook.ReceiveWebhookEvent(r, keys)
		if err != nil {
			// El error no incluye el token. Se loguea en warn: un 401 acá es
			// tráfico ajeno a LiveKit o una clave mal configurada.
			logger.WarnContext(r.Context(), "livekit webhook rejected",
				"correlationId", correlationID,
				"error", err,
			)
			problem.Write(w, r, http.StatusUnauthorized, "No autenticado", "La firma del aviso no es válida.")
			return
		}

		roomName := event.GetRoom().GetName()
		if _, relevant := roomChangeEvents[event.GetEvent()]; !relevant {
			// Debug: LiveKit manda muchos avisos que no cambian la lista
			// (track_*, room_started) y no hay nada que seguir en ellos.
			logger.DebugContext(r.Context(), "livekit webhook ignored",
				"correlationId", correlationID,
				"eventId", event.GetId(),
				"event", event.GetEvent(),
				"roomName", roomName,
			)
			w.WriteHeader(http.StatusOK)
			return
		}

		if err := syncer.SyncRoom(r.Context(), roomName, correlationID); err != nil {
			logger.ErrorContext(r.Context(), "sync voice room failed",
				"correlationId", correlationID,
				"eventId", event.GetId(),
				"event", event.GetEvent(),
				"roomName", roomName,
				"error", err,
			)
			problem.Write(w, r, http.StatusInternalServerError, "Error interno", "No pudimos procesar el aviso de la sala de voz.")
			return
		}
		// Info: es lo que dice qué instancia atendió el webhook. El "fanned
		// out" del consumer lo loguean todas las instancias, no distingue a
		// ésta. El correlationId lo une con el de las demás.
		logger.InfoContext(r.Context(), "livekit webhook processed",
			"correlationId", correlationID,
			"eventId", event.GetId(),
			"event", event.GetEvent(),
			"roomName", roomName,
		)
		w.WriteHeader(http.StatusOK)
	}
}
