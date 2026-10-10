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
	"github.com/Discordia-Grupo-16/discordia-chat/internal/problem"
)

const (
	defaultHistoryLimit = 50
	maxHistoryLimit     = 100
)

// MessageHistoryStore is what the history handler needs from persistence.
// *repository.MessageStore implements this.
type MessageHistoryStore interface {
	GetHistory(ctx context.Context, channelID string, beforeID *string, limit int) ([]domain.Message, bool, error)
	GetAfter(ctx context.Context, channelID, afterID string) ([]domain.Message, bool, error)
}

// Messages handles GET /api/v1/channels/{channelId}/messages.
//
// Without query params: returns the last defaultHistoryLimit messages.
// ?before=<messageId>: messages before that cursor (scroll up pagination).
// ?after=<messageId>: messages after that cursor (reconnect resync). Returns 404 if the anchor does not exist in the channel.
// ?limit=N: overrides the limit (max maxHistoryLimit, only applies to before/no-params).
//
// Requires X-User-Id injected by the gateway. The user must be an active member
// of the server that owns the channel.
func Messages(auth Authorization, store MessageHistoryStore, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		raw := r.Header.Get("X-User-Id")
		if raw == "" {
			problem.Unauthorized(w, r, "missing X-User-Id")
			return
		}
		id, err := uuid.Parse(raw)
		if err != nil {
			problem.Unauthorized(w, r, "invalid X-User-Id")
			return
		}
		userID := id.String()

		channelID := r.PathValue("channelId")

		channel, err := auth.Channel(r.Context(), channelID)
		if errors.Is(err, domain.ErrChannelNotFound) {
			problem.NotFound(w, r, "channel not found")
			return
		}
		if err != nil {
			logger.Error("read channel projection failed", "channelId", channelID, "error", err)
			problem.Internal(w, r)
			return
		}

		member, err := auth.IsActiveMember(r.Context(), channel.ServerID, userID)
		if err != nil {
			logger.Error("read membership projection failed", "serverId", channel.ServerID, "error", err)
			problem.Internal(w, r)
			return
		}
		if !member {
			problem.Forbidden(w, r, "not a member of this server")
			return
		}

		q := r.URL.Query()

		if afterID := q.Get("after"); afterID != "" {
			if _, err := uuid.Parse(afterID); err != nil {
				problem.BadRequest(w, r, "after must be a valid UUID")
				return
			}
			msgs, hasMore, err := store.GetAfter(r.Context(), channelID, afterID)
			if errors.Is(err, domain.ErrAfterAnchorNotFound) {
				problem.NotFound(w, r, "after anchor not found in this channel")
				return
			}
			if err != nil {
				logger.Error("get after failed", "channelId", channelID, "error", err)
				problem.Internal(w, r)
				return
			}
			writeJSON(w, historyResponse{Data: toResponseSlice(msgs), HasMore: hasMore})
			return
		}

		if rawLimit := q.Get("limit"); rawLimit != "" {
			n, err := strconv.Atoi(rawLimit)
			if err != nil || n <= 0 {
				problem.BadRequest(w, r, "limit must be a positive integer")
				return
			}
		}

		limit := defaultHistoryLimit
		if rawLimit := q.Get("limit"); rawLimit != "" {
			if n, err := strconv.Atoi(rawLimit); err == nil && n > 0 {
				if n > maxHistoryLimit {
					n = maxHistoryLimit
				}
				limit = n
			}
		}

		var beforeID *string
		if b := q.Get("before"); b != "" {
			if _, err := uuid.Parse(b); err != nil {
				problem.BadRequest(w, r, "before must be a valid UUID")
				return
			}
			beforeID = &b
		}

		msgs, hasMore, err := store.GetHistory(r.Context(), channelID, beforeID, limit)
		if err != nil {
			logger.Error("get history failed", "channelId", channelID, "error", err)
			problem.Internal(w, r)
			return
		}
		writeJSON(w, historyResponse{Data: toResponseSlice(msgs), HasMore: hasMore})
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
	Data    []messageResponse `json:"data"`
	HasMore bool              `json:"hasMore"`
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
