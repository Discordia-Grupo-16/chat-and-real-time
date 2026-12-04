package transport

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/problem"
)

// maxReportSnapshotIDs es el máximo de mensajes por pedido: una página de
// grupos de community trae hasta 50.
const maxReportSnapshotIDs = 50

// MemberAccessReader lee la membresía y el bitmask de un usuario en un
// servidor. *repository.ProjectionStore lo implementa.
type MemberAccessReader interface {
	MemberAccess(ctx context.Context, serverID, userID string) (domain.MemberAccess, error)
}

// ReportSnapshotReader lee las copias de los mensajes reportados.
// *repository.ReportSnapshotStore lo implementa.
type ReportSnapshotReader interface {
	// ByMessages devuelve las copias de esos mensajes en serverID, válidas o no.
	ByMessages(ctx context.Context, serverID string, messageIDs []string) ([]domain.ReportSnapshot, error)
}

// reportSnapshotDTO es ReportSnapshot del contrato. Los campos del mensaje
// van siempre, en null en una copia inválida; attachments va siempre como
// lista, vacía si no tenía o es inválida. El motivo interno de una inválida
// no sale: es para el log.
type reportSnapshotDTO struct {
	ReportID  string  `json:"reportId"`
	MessageID string  `json:"messageId"`
	ChannelID string  `json:"channelId"`
	Status    string  `json:"status"`
	AuthorID  *string `json:"authorId"`
	Content   *string `json:"content"`
	// Attachments son las referencias a los adjuntos (Cloudinary).
	Attachments []attachmentResponse `json:"attachments"`
	CreatedAt   *time.Time           `json:"createdAt"`
	EditedAt    *time.Time           `json:"editedAt"`
	DeletedAt   *time.Time           `json:"deletedAt"`
}

type reportSnapshotsResponse struct {
	Data []reportSnapshotDTO `json:"data"`
}

func toReportSnapshotDTO(s domain.ReportSnapshot) reportSnapshotDTO {
	dto := reportSnapshotDTO{
		ReportID:    s.ReportID,
		MessageID:   s.MessageID,
		ChannelID:   s.ChannelID,
		Status:      string(s.Status),
		Attachments: []attachmentResponse{},
	}
	if s.Status != domain.SnapshotCaptured {
		return dto
	}
	author, content := s.AuthorID, s.Content
	dto.AuthorID = &author
	dto.Content = &content
	dto.CreatedAt = s.CreatedAt
	dto.EditedAt = s.EditedAt
	dto.DeletedAt = s.DeletedAt
	for _, a := range s.Attachments {
		dto.Attachments = append(dto.Attachments, attachmentResponse{URL: a.URL, Filename: a.Filename, ContentType: a.ContentType})
	}
	return dto
}

// ReportSnapshots atiende GET /servers/{serverId}/report-snapshots: las copias
// de los mensajes reportados, para la vista de pendientes de los moderadores
// (ADR-0021). Los reportes viven en community; el cliente las cruza por
// reportId.
//
// Pide MODERATE_MEMBERS en la proyección: quien no es miembro activo o no lo
// tiene recibe 403, sin leer nada. Un reporte cuya copia todavía no se guardó
// no aparece. Ni el contenido ni los ids pedidos van al log.
func ReportSnapshots(members MemberAccessReader, snapshots ReportSnapshotReader, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := uuid.Parse(r.Header.Get("X-User-Id"))
		if err != nil {
			problem.Write(w, r, http.StatusUnauthorized, "No autenticado", "Falta la identidad del usuario o no es válida.")
			return
		}
		correlationID := r.Header.Get("X-Correlation-Id")
		if correlationID == "" {
			correlationID = uuid.NewString()
		}
		serverID := r.PathValue("serverId")

		access, err := members.MemberAccess(r.Context(), serverID, id.String())
		if err != nil {
			logger.ErrorContext(r.Context(), "read membership projection failed",
				"correlationId", correlationID, "serverId", serverID, "error", err)
			problem.Write(w, r, http.StatusInternalServerError, "Error interno", "No pudimos leer los reportes. Probá de nuevo.")
			return
		}
		if !access.Active || !domain.HasPermission(access.Permissions, domain.PermissionModerateMembers) {
			problem.Write(w, r, http.StatusForbidden, "Sin permiso", "No tenés permiso para ver los reportes.")
			return
		}

		messageIDs, ok := parseMessageIDs(r.URL.Query().Get("messageIds"))
		if !ok {
			problem.Write(w, r, http.StatusUnprocessableEntity, "Pedido inválido",
				"messageIds tiene que llevar entre 1 y 50 ids de mensaje separados por coma.")
			return
		}

		found, err := snapshots.ByMessages(r.Context(), serverID, messageIDs)
		if err != nil {
			logger.ErrorContext(r.Context(), "read report snapshots failed",
				"correlationId", correlationID, "serverId", serverID, "error", err)
			problem.Write(w, r, http.StatusInternalServerError, "Error interno", "No pudimos leer los reportes. Probá de nuevo.")
			return
		}

		// Nunca nil: un nil se codificaría como null y el contrato pide un array.
		body := reportSnapshotsResponse{Data: make([]reportSnapshotDTO, 0, len(found))}
		for _, s := range found {
			body.Data = append(body.Data, toReportSnapshotDTO(s))
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(body)
	}
}

// parseMessageIDs valida la lista de ids separados por coma: entre 1 y
// maxReportSnapshotIDs UUID, en su forma canónica.
func parseMessageIDs(raw string) ([]string, bool) {
	if raw == "" {
		return nil, false
	}
	parts := strings.Split(raw, ",")
	if len(parts) > maxReportSnapshotIDs {
		return nil, false
	}
	ids := make([]string, 0, len(parts))
	for _, part := range parts {
		id, err := uuid.Parse(part)
		if err != nil {
			return nil, false
		}
		ids = append(ids, id.String())
	}
	return ids, true
}
