package transport

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

const (
	defaultHistoryLimit = 50
	maxHistoryLimit     = 100
)

// MessageHistoryStore es lo que el handler de historial necesita de la
// persistencia. *repository.MessageStore lo implementa.
type MessageHistoryStore interface {
	GetHistory(ctx context.Context, channelID string, beforeID *string, limit int) ([]domain.Message, bool, error)
	GetAfter(ctx context.Context, channelID, afterID string) ([]domain.Message, error)
}

// Messages maneja GET /api/v1/channels/{channelId}/messages.
//
// Sin query params: devuelve los últimos defaultHistoryLimit mensajes del canal.
// ?before=<messageId>: devuelve mensajes anteriores a ese id (scroll hacia arriba).
// ?after=<messageId>: devuelve mensajes posteriores a ese id (resync al reconectar).
// ?limit=N: sobreescribe el límite (máx maxHistoryLimit, solo aplica a before/sin params).
//
// Requiere X-User-Id (inyectado por el gateway). El usuario debe ser miembro
// activo del servidor dueño del canal.
func Messages(auth Authorization, store MessageHistoryStore, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		raw := r.Header.Get("X-User-Id")
		if raw == "" {
			writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "missing X-User-Id")
			return
		}
		id, err := uuid.Parse(raw)
		if err != nil {
			writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "invalid X-User-Id")
			return
		}
		userID := id.String()

		channelID := r.PathValue("channelId")

		channel, err := auth.Channel(r.Context(), channelID)
		if errors.Is(err, domain.ErrChannelNotFound) {
			writeError(w, http.StatusNotFound, "CHANNEL_NOT_FOUND", "channel not found")
			return
		}
		if err != nil {
			logger.Error("read channel projection failed", "channelId", channelID, "error", err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "internal error")
			return
		}

		member, err := auth.IsActiveMember(r.Context(), channel.ServerID, userID)
		if err != nil {
			logger.Error("read membership projection failed", "serverId", channel.ServerID, "error", err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "internal error")
			return
		}
		if !member {
			writeError(w, http.StatusForbidden, "FORBIDDEN", "not a member of this server")
			return
		}

		q := r.URL.Query()

		if afterID := q.Get("after"); afterID != "" {
			msgs, err := store.GetAfter(r.Context(), channelID, afterID)
			if err != nil {
				logger.Error("get after failed", "channelId", channelID, "error", err)
				writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "internal error")
				return
			}
			writeJSON(w, historyResponse{Messages: toResponseSlice(msgs), HasMore: false})
			return
		}

		limit := defaultHistoryLimit
		if raw := q.Get("limit"); raw != "" {
			if n, err := strconv.Atoi(raw); err == nil && n > 0 {
				if n > maxHistoryLimit {
					n = maxHistoryLimit
				}
				limit = n
			}
		}

		var beforeID *string
		if b := q.Get("before"); b != "" {
			beforeID = &b
		}

		msgs, hasMore, err := store.GetHistory(r.Context(), channelID, beforeID, limit)
		if err != nil {
			logger.Error("get history failed", "channelId", channelID, "error", err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "internal error")
			return
		}
		writeJSON(w, historyResponse{Messages: toResponseSlice(msgs), HasMore: hasMore})
	}
}

type messageResponse struct {
	MessageID       string    `json:"messageId"`
	ChannelID       string    `json:"channelId"`
	ServerID        string    `json:"serverId"`
	AuthorID        string    `json:"authorId"`
	Content         string    `json:"content"`
	CreatedAt       time.Time `json:"createdAt"`
	ClientMessageID string    `json:"clientMessageId"`
}

type historyResponse struct {
	Messages []messageResponse `json:"messages"`
	HasMore  bool              `json:"hasMore"`
}

func toResponseSlice(msgs []domain.Message) []messageResponse {
	out := make([]messageResponse, len(msgs))
	for i, m := range msgs {
		out[i] = messageResponse{
			MessageID:       m.ID,
			ChannelID:       m.ChannelID,
			ServerID:        m.ServerID,
			AuthorID:        m.AuthorID,
			Content:         m.Content,
			CreatedAt:       m.CreatedAt,
			ClientMessageID: m.ClientMessageID,
		}
	}
	return out
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Error("write json response failed", "error", err)
	}
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]string{
			"code":    code,
			"message": message,
		},
	})
}
