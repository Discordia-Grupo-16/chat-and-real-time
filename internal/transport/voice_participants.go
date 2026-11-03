package transport

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/problem"
)

// ServerViewer responde si un usuario puede ver un servidor: es miembro activo
// y tiene VIEW_CHANNEL. *repository.ProjectionStore lo implementa.
//
// Es un puerto mínimo a propósito, como MembershipReader en bus: el snapshot
// solo necesita esta pregunta y no el resto de access.Projection.
type ServerViewer interface {
	CanViewServer(ctx context.Context, serverID, userID string) (bool, error)
}

// VoiceRosterReader lee las salas de voz con gente de un servidor.
// *repository.VoiceRoomStore lo implementa.
type VoiceRosterReader interface {
	ByServer(ctx context.Context, serverID string) ([]domain.VoiceRoom, error)
}

// voiceParticipantsResponse es el cuerpo del 200, con el envelope data.
type voiceParticipantsResponse struct {
	Data []voiceRoomParticipants `json:"data"`
}

// voiceRoomParticipants es VoiceRoomParticipants del contrato. No lleva el
// serverId: ya está en el path.
type voiceRoomParticipants struct {
	ChannelID    string                `json:"channelId"`
	Participants []voiceParticipantDTO `json:"participants"`
	SyncedAt     time.Time             `json:"syncedAt"` // RFC 3339 en UTC
}

type voiceParticipantDTO struct {
	UserID   string    `json:"userId"`
	JoinedAt time.Time `json:"joinedAt"` // RFC 3339 en UTC
}

// VoiceParticipants atiende GET /servers/{serverId}/voice-participants: quién
// está conectado a cada canal de voz del servidor (SCRUM-54, W12). Es la foto
// inicial al abrir un servidor y la relectura al reconectar: los frames
// voice-participants.updated que se perdieron con el socket caído no vuelven.
//
// Autoriza con CanViewServer, igual que la suscripción del WebSocket (ADR-0011):
// quien no es miembro activo con VIEW_CHANNEL recibe 403, no una lista vacía,
// para no confirmar si el servidor existe. Devuelve solo las salas con gente; un
// canal ausente está vacío. Cada sala trae su syncedAt para que el cliente
// descarte fotos más viejas que la que ya tiene (W13).
//
// roster puede ser nil: es la voz sin configurar. Entonces no hay nadie en
// ninguna sala y la respuesta es 200 con data vacío, no un error, así el cliente
// no necesita saber cómo está configurado el entorno.
//
// X-Correlation-Id se usa solo para los logs; si falta, se genera uno.
func VoiceParticipants(viewer ServerViewer, roster VoiceRosterReader, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := uuid.Parse(r.Header.Get("X-User-Id"))
		if err != nil {
			problem.Write(w, r, http.StatusUnauthorized, "No autenticado", "Falta la identidad del usuario o no es válida.")
			return
		}
		userID := id.String()

		correlationID := r.Header.Get("X-Correlation-Id")
		if correlationID == "" {
			correlationID = uuid.NewString()
		}
		serverID := r.PathValue("serverId")

		canView, err := viewer.CanViewServer(r.Context(), serverID, userID)
		if err != nil {
			logger.ErrorContext(r.Context(), "read membership projection failed",
				"correlationId", correlationID,
				"serverId", serverID,
				"error", err,
			)
			problem.Write(w, r, http.StatusInternalServerError, "Error interno", "No pudimos leer los participantes de voz. Probá de nuevo.")
			return
		}
		if !canView {
			problem.Write(w, r, http.StatusForbidden, "Sin permiso", "No tenés permiso para ver este servidor.")
			return
		}

		// Nunca nil: un nil se codificaría como null y el contrato pide un array.
		body := voiceParticipantsResponse{Data: []voiceRoomParticipants{}}
		if roster != nil {
			rooms, err := roster.ByServer(r.Context(), serverID)
			if err != nil {
				logger.ErrorContext(r.Context(), "read voice roster failed",
					"correlationId", correlationID,
					"serverId", serverID,
					"error", err,
				)
				problem.Write(w, r, http.StatusInternalServerError, "Error interno", "No pudimos leer los participantes de voz. Probá de nuevo.")
				return
			}
			for _, room := range rooms {
				participants := make([]voiceParticipantDTO, 0, len(room.Participants))
				for _, participant := range room.Participants {
					participants = append(participants, voiceParticipantDTO{
						UserID:   participant.UserID,
						JoinedAt: participant.JoinedAt.UTC(),
					})
				}
				body.Data = append(body.Data, voiceRoomParticipants{
					ChannelID:    room.ChannelID,
					Participants: participants,
					SyncedAt:     room.SyncedAt.UTC(),
				})
			}
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(body)
	}
}
