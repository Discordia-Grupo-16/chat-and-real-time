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
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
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
// of the server that owns the channel and must hold VIEW_CHANNEL on it.
//
// El permiso se chequea acá y no solo en la interfaz, por la misma razón que en
// el envío de mensajes: esconder el canal evita el error, no la lectura. Sin
// este chequeo, alguien sin VIEW_CHANNEL no ve el canal en la pantalla pero se
// trae todo el historial llamando al endpoint a mano.
//
// Los permisos del CP2 son por servidor (ADR-0011), así que la respuesta vale
// para todos los canales del servidor. Con los permisos por canal (ADR-0012,
// SCRUM-66) esto leería channelOverrides[channelID] ?? permissions.
func Messages(auth Authorization, store MessageHistoryStore, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		raw := r.Header.Get("X-User-Id")
		if raw == "" {
			problem.Unauthorized(w, r, "falta X-User-Id")
			return
		}
		id, err := uuid.Parse(raw)
		if err != nil {
			problem.Unauthorized(w, r, "X-User-Id inválido")
			return
		}
		userID := id.String()

		correlationID := r.Header.Get("X-Correlation-Id")

		channelID := r.PathValue("channelId")

		channel, err := auth.Channel(r.Context(), channelID)
		if errors.Is(err, domain.ErrChannelNotFound) {
			problem.NotFound(w, r, "canal no encontrado")
			return
		}
		if err != nil {
			logger.Error("read channel projection failed", "channelId", channelID, "correlationId", correlationID, "error", err)
			problem.Internal(w, r)
			return
		}

		access, err := auth.MemberAccess(r.Context(), channel.ServerID, userID)
		if err != nil {
			logger.Error("read membership projection failed", "serverId", channel.ServerID, "correlationId", correlationID, "error", err)
			problem.Internal(w, r)
			return
		}
		if !access.Active {
			problem.Forbidden(w, r, "no es miembro de este servidor")
			return
		}
		if !domain.HasPermission(access.Permissions, domain.PermissionViewChannel) {
			problem.Forbidden(w, r, "no tenés permiso para ver los canales de este servidor")
			return
		}

		q := r.URL.Query()

		if q.Get("before") != "" && q.Get("after") != "" {
			problem.BadRequest(w, r, "no se pueden usar before y after simultáneamente")
			return
		}

		if raw := q.Get("after"); raw != "" {
			parsedAfter, err := uuid.Parse(raw)
			if err != nil {
				problem.BadRequest(w, r, "after debe ser un UUID válido")
				return
			}
			afterID := parsedAfter.String()
			msgs, hasMore, err := store.GetAfter(r.Context(), channelID, afterID)
			if errors.Is(err, domain.ErrAfterAnchorNotFound) {
				problem.NotFound(w, r, "ancla after no encontrada en este canal")
				return
			}
			if err != nil {
				logger.Error("get after failed", "channelId", channelID, "correlationId", correlationID, "error", err)
				problem.Internal(w, r)
				return
			}
			writeJSON(w, historyResponse{Data: toResponseSlice(msgs), HasMore: hasMore})
			return
		}

		limit := defaultHistoryLimit
		if rawLimit := q.Get("limit"); rawLimit != "" {
			n, err := strconv.Atoi(rawLimit)
			if err != nil || n <= 0 {
				problem.BadRequest(w, r, "limit debe ser un entero positivo")
				return
			}
			if n > maxHistoryLimit {
				problem.BadRequest(w, r, "limit no puede superar "+strconv.Itoa(maxHistoryLimit))
				return
			}
			limit = n
		}

		var beforeID *string
		if b := q.Get("before"); b != "" {
			parsedBefore, err := uuid.Parse(b)
			if err != nil {
				problem.BadRequest(w, r, "before debe ser un UUID válido")
				return
			}
			normalized := parsedBefore.String()
			beforeID = &normalized
		}

		msgs, hasMore, err := store.GetHistory(r.Context(), channelID, beforeID, limit)
		if errors.Is(err, domain.ErrBeforeAnchorNotFound) {
			problem.NotFound(w, r, "ancla before no encontrada en este canal")
			return
		}
		if err != nil {
			logger.Error("get history failed", "channelId", channelID, "correlationId", correlationID, "error", err)
			problem.Internal(w, r)
			return
		}
		writeJSON(w, historyResponse{Data: toResponseSlice(msgs), HasMore: hasMore})
	}
}

type attachmentResponse struct {
	URL         string `json:"url"`
	Filename    string `json:"filename"`
	ContentType string `json:"contentType"`
}

type messageResponse struct {
	MessageID string    `json:"messageId"`
	ChannelID string    `json:"channelId"`
	ServerID  string    `json:"serverId"`
	AuthorID  string    `json:"authorId"`
	Content   string    `json:"content"`
	CreatedAt time.Time `json:"createdAt"`
	// EditedAt es null mientras el mensaje nunca se editó (SCRUM-44).
	EditedAt        *time.Time           `json:"editedAt"`
	ClientMessageID string               `json:"clientMessageId"`
	Attachments     []attachmentResponse `json:"attachments,omitempty"`
	// Reactions es [] y no null para un mensaje sin reacciones (SCRUM-49).
	Reactions        []realtime.Reaction `json:"reactions"`
	ReactionsVersion int64               `json:"reactionsVersion"`
	// Mentions trae las dos listas vacías y everyone en false si el mensaje no
	// menciona a nadie o es anterior a SCRUM-47 (SCRUM-47).
	Mentions realtime.Mentions `json:"mentions"`
}

type historyResponse struct {
	Data    []messageResponse `json:"data"`
	HasMore bool              `json:"hasMore"`
}

func toResponseSlice(msgs []domain.Message) []messageResponse {
	out := make([]messageResponse, len(msgs))
	for i, m := range msgs {
		out[i] = toMessageResponse(m)
	}
	return out
}

func toMessageResponse(m domain.Message) messageResponse {
	attachments := make([]attachmentResponse, len(m.Attachments))
	for i, a := range m.Attachments {
		attachments[i] = attachmentResponse{URL: a.URL, Filename: a.Filename, ContentType: a.ContentType}
	}
	return messageResponse{
		MessageID:        m.ID,
		ChannelID:        m.ChannelID,
		ServerID:         m.ServerID,
		AuthorID:         m.AuthorID,
		Content:          m.Content,
		CreatedAt:        m.CreatedAt,
		EditedAt:         m.EditedAt,
		ClientMessageID:  m.ClientMessageID,
		Attachments:      attachments,
		Reactions:        toReactionPayload(m.Reactions),
		ReactionsVersion: m.ReactionsVersion,
		Mentions:         toMentionsPayload(m.Mentions),
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Error("write json response failed", "error", err)
	}
}
