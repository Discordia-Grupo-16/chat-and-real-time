package bus

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// Eventos de los reportes de community (ADR-0020). community los publica
// después del commit; ninguno lleva el motivo ni el contenido del mensaje.
const (
	EventReportCreated  = "community.report.created"
	EventReportReviewed = "community.report.reviewed"
)

// Tipos de lo reportado en community.report.created.
const (
	ReportTargetMessage = "message"
	ReportTargetUser    = "user"
)

// ReportSnapshotsQueue nombra la cola COMPARTIDA que guarda la copia de los
// mensajes reportados: escribe en el Mongo de chat, que es uno solo, así que
// la copia la guarda una sola instancia. Con SERVICE_NAME=chat es
// chat.report-snapshots.
func ReportSnapshotsQueue(serviceName string) string {
	return serviceName + ".report-snapshots"
}

// ReportCreated es el `data` de community.report.created. ChannelID es nil en
// un reporte de usuario.
type ReportCreated struct {
	ReportID   string  `json:"reportId"`
	ServerID   string  `json:"serverId"`
	ReporterID string  `json:"reporterId"`
	TargetType string  `json:"targetType"`
	TargetID   string  `json:"targetId"`
	ChannelID  *string `json:"channelId"`
}

// SnapshotMessages es lo que la copia necesita de los mensajes.
// *repository.MessageStore lo implementa: Find encuentra también los borrados.
type SnapshotMessages interface {
	Find(ctx context.Context, channelID, messageID string) (domain.Message, error)
}

// SnapshotWriter guarda las copias. *repository.ReportSnapshotStore lo
// implementa: guardar dos veces la misma conserva la primera.
type SnapshotWriter interface {
	Save(ctx context.Context, s domain.ReportSnapshot) error
}

// SubscribeReportSnapshots registra el consumidor de community.report.created
// sobre la cola compartida queue (ver ReportSnapshotsQueue). No bloquea.
func SubscribeReportSnapshots(ctx context.Context, bus pubsub.Bus, queue string, messages SnapshotMessages, snapshots SnapshotWriter, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue:       pubsub.SharedQueue(queue),
		BindingKeys: []string{EventReportCreated},
	}
	if err := bus.Subscribe(ctx, spec, reportSnapshotHandler(messages, snapshots, logger)); err != nil {
		return fmt.Errorf("subscribe to report snapshots: %w", err)
	}
	return nil
}

func reportSnapshotHandler(messages SnapshotMessages, snapshots SnapshotWriter, logger *slog.Logger) pubsub.Handler {
	return func(ctx context.Context, event pubsub.Envelope) error {
		return nil
	}
}
