package transport

import (
	"context"
	"log/slog"
	"net/http"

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

// ReportSnapshots atiende GET /servers/{serverId}/report-snapshots.
func ReportSnapshots(members MemberAccessReader, snapshots ReportSnapshotReader, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		problem.Write(w, r, http.StatusNotImplemented, "No implementado", "Todavía no.")
	}
}
