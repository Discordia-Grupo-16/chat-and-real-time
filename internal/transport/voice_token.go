package transport

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// VoiceTokenIssuer es lo que el handler del token necesita del servicio de
// voz. *voice.Service lo implementa.
type VoiceTokenIssuer interface {
	IssueToken(ctx context.Context, userID, channelID, correlationID string) (domain.VoiceToken, error)
}

// VoiceToken atiende POST /channels/{channelId}/voice-tokens: autoriza al
// usuario de X-User-Id en el canal del path y le devuelve un token para la
// sala de voz (SCRUM-51).
func VoiceToken(_ VoiceTokenIssuer, _ *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		writeVoiceProblem(w, r, http.StatusNotImplemented, "No implementado", "El token de voz todavía no está disponible.")
	}
}
