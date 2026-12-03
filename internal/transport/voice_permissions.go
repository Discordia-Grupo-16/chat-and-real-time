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

// VoicePermissionsRefresher es lo que el handler necesita del servicio de voz.
// *voice.Service lo implementa.
type VoicePermissionsRefresher interface {
	RefreshPublishPermission(ctx context.Context, userID, channelID, correlationID string) (domain.VoicePublishState, error)
}

// voicePermissionsResponse es el cuerpo del 200, con el envelope data.
type voicePermissionsResponse struct {
	Data voicePermissionsData `json:"data"`
}

type voicePermissionsData struct {
	CanPublish       bool       `json:"canPublish"`
	MutedUntil       *time.Time `json:"mutedUntil"` // RFC 3339 en UTC; null si puede publicar
	RemainingSeconds int        `json:"remainingSeconds"`
}

// VoicePermissions atiende PUT /channels/{channelId}/voice-permissions: vuelve
// a evaluar si el usuario de X-User-Id puede publicar en la sala del canal y se
// lo aplica en LiveKit (SCRUM-71). El cliente lo llama cuando cree que su
// silencio venció; chat no le cree y lee su propia proyección.
//
// X-Correlation-Id se maneja como en VoiceToken. Los errores se traducen igual
// que en el token de voz.
func VoicePermissions(refresher VoicePermissionsRefresher, logger *slog.Logger) http.HandlerFunc {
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
		channelID := r.PathValue("channelId")

		state, err := refresher.RefreshPublishPermission(r.Context(), userID, channelID, correlationID)
		if err != nil {
			writeVoiceError(w, r, logger, err, correlationID, voiceErrorTexts{
				forbiddenTitle:  "Sin permiso para la voz",
				forbiddenDetail: "No tenés permiso para usar este canal de voz.",
				notVoiceDetail:  "Solo los canales de voz tienen permisos de voz.",
				internalDetail:  "No pudimos actualizar tus permisos de voz. Probá de nuevo.",
				logMessage:      "refresh voice permissions failed",
			})
			return
		}

		var mutedUntil *time.Time
		if state.MutedUntil != nil {
			until := state.MutedUntil.UTC()
			mutedUntil = &until
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(voicePermissionsResponse{Data: voicePermissionsData{
			CanPublish:       state.CanPublish,
			MutedUntil:       mutedUntil,
			RemainingSeconds: state.RemainingSeconds,
		}})
	}
}
