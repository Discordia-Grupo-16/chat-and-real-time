package transport

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/google/uuid"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/problem"
)

const (
	defaultSearchLimit = 50
	maxSearchLimit     = 100
)

// SearchAuth is the subset of the projection that SearchMessages needs.
type SearchAuth interface {
	MemberAccess(ctx context.Context, serverID, userID string) (domain.MemberAccess, error)
}

// SearchChannelReader lists the text channels of a server.
type SearchChannelReader interface {
	TextChannels(ctx context.Context, serverIDs []string) ([]domain.Channel, error)
}

// MessageSearchStore is what the search handler needs from persistence.
type MessageSearchStore interface {
	Search(ctx context.Context, channelIDs []string, query, authorID string, beforeID *string, limit int) ([]domain.Message, bool, error)
}

// SearchMessages handles GET /api/v1/servers/{serverId}/messages/search.
//
// At least one of q or authorId must be provided. Results are newest-first
// and paginated with ?before=<messageId> and ?limit=N (default 50, max 100).
// The caller must be an active member of the server with VIEW_CHANNEL.
func SearchMessages(auth SearchAuth, channels SearchChannelReader, store MessageSearchStore, logger *slog.Logger) http.HandlerFunc {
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
		serverID := r.PathValue("serverId")

		access, err := auth.MemberAccess(r.Context(), serverID, userID)
		if err != nil {
			logger.Error("read membership projection failed", "serverId", serverID, "correlationId", correlationID, "error", err)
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
		query := q.Get("q")
		authorID := q.Get("authorId")

		if query == "" && authorID == "" {
			problem.BadRequest(w, r, "se requiere al menos un filtro: q o authorId")
			return
		}

		if authorID != "" {
			parsed, err := uuid.Parse(authorID)
			if err != nil {
				problem.BadRequest(w, r, "authorId debe ser un UUID válido")
				return
			}
			authorID = parsed.String()
		}

		limit := defaultSearchLimit
		if rawLimit := q.Get("limit"); rawLimit != "" {
			n, err := strconv.Atoi(rawLimit)
			if err != nil || n <= 0 {
				problem.BadRequest(w, r, "limit debe ser un entero positivo")
				return
			}
			if n > maxSearchLimit {
				problem.BadRequest(w, r, "limit no puede superar "+strconv.Itoa(maxSearchLimit))
				return
			}
			limit = n
		}

		var beforeID *string
		if b := q.Get("before"); b != "" {
			parsed, err := uuid.Parse(b)
			if err != nil {
				problem.BadRequest(w, r, "before debe ser un UUID válido")
				return
			}
			normalized := parsed.String()
			beforeID = &normalized
		}

		chans, err := channels.TextChannels(r.Context(), []string{serverID})
		if err != nil {
			logger.Error("list text channels failed", "serverId", serverID, "correlationId", correlationID, "error", err)
			problem.Internal(w, r)
			return
		}

		if len(chans) == 0 {
			writeJSON(w, historyResponse{Data: []messageResponse{}, HasMore: false})
			return
		}

		channelIDs := make([]string, len(chans))
		for i, c := range chans {
			channelIDs[i] = c.ID
		}

		msgs, hasMore, err := store.Search(r.Context(), channelIDs, query, authorID, beforeID, limit)
		if errors.Is(err, domain.ErrBeforeAnchorNotFound) {
			problem.NotFound(w, r, "ancla before no encontrada en este servidor")
			return
		}
		if err != nil {
			logger.Error("search messages failed", "serverId", serverID, "correlationId", correlationID, "error", err)
			problem.Internal(w, r)
			return
		}

		writeJSON(w, historyResponse{Data: toResponseSlice(msgs), HasMore: hasMore})
	}
}
