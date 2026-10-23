package transport

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/access"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/problem"
)

// VoiceTokenIssuer es lo que el handler del token necesita del servicio de
// voz. *voice.Service lo implementa.
type VoiceTokenIssuer interface {
	IssueToken(ctx context.Context, userID, channelID, correlationID string) (domain.VoiceToken, error)
}

// voiceTokenResponse es el cuerpo del 200, con el envelope data.
type voiceTokenResponse struct {
	Data voiceTokenData `json:"data"`
}

type voiceTokenData struct {
	Token     string    `json:"token"`
	URL       string    `json:"url"`
	RoomName  string    `json:"roomName"`
	ExpiresAt time.Time `json:"expiresAt"` // RFC 3339 en UTC
}

// VoiceToken atiende POST /channels/{channelId}/voice-tokens: autoriza al
// usuario de X-User-Id en el canal del path y le devuelve un token para la
// sala de voz (SCRUM-51).
//
// X-Correlation-Id viaja hasta el servicio para los logs; si falta, se genera
// uno, como en el handshake del WebSocket. Un error inesperado se loguea acá
// con ese id y el usuario solo recibe un mensaje genérico.
func VoiceToken(issuer VoiceTokenIssuer, logger *slog.Logger) http.HandlerFunc {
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

		token, err := issuer.IssueToken(r.Context(), userID, channelID, correlationID)
		if err != nil {
			writeVoiceTokenError(w, r, logger, err, correlationID)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(voiceTokenResponse{Data: voiceTokenData{
			Token:     token.Token,
			URL:       token.URL,
			RoomName:  token.RoomName,
			ExpiresAt: token.ExpiresAt.UTC(),
		}})
	}
}

// writeVoiceTokenError traduce un error de IssueToken a su problem+json.
func writeVoiceTokenError(w http.ResponseWriter, r *http.Request, logger *slog.Logger, err error, correlationID string) {
	switch {
	case errors.Is(err, access.ErrForbidden):
		problem.Write(w, r, http.StatusForbidden, "Sin permiso para unirse", "No tenés permiso para unirte a este canal de voz.")
	case errors.Is(err, domain.ErrChannelNotFound):
		problem.Write(w, r, http.StatusNotFound, "Canal no encontrado", "El canal no existe o fue borrado.")
	case errors.Is(err, domain.ErrNotVoiceChannel):
		problem.Write(w, r, http.StatusUnprocessableEntity, "El canal no es de voz", "Solo te podés unir a canales de voz.")
	case errors.Is(err, domain.ErrVoiceUnavailable):
		problem.Write(w, r, http.StatusServiceUnavailable, "La voz no está disponible", "El canal de voz no está disponible en este momento.")
	default:
		logger.ErrorContext(r.Context(), "issue voice token failed",
			"correlationId", correlationID,
			"channelId", r.PathValue("channelId"),
			"error", err,
		)
		problem.Write(w, r, http.StatusInternalServerError, "Error interno", "No pudimos unirte al canal de voz. Probá de nuevo.")
	}
}
