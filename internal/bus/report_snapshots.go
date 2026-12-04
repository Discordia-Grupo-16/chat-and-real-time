package bus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// Eventos de los reportes de community (ADR-0021). community los publica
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
		var data ReportCreated
		if err := event.UnmarshalData(&data); err != nil {
			return pubsub.Permanent(err)
		}
		if data.TargetType != ReportTargetMessage {
			return nil
		}
		snapshot, err := takeSnapshot(ctx, messages, event, data)
		if err != nil {
			return err
		}
		if err := snapshots.Save(ctx, snapshot); err != nil {
			return err
		}
		// Ni el contenido ni quién reportó van al log.
		logger.DebugContext(ctx, "report snapshot saved",
			"reportId", snapshot.ReportID,
			"status", snapshot.Status,
			"invalidReason", snapshot.InvalidReason,
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
		)
		return nil
	}
}

// takeSnapshot copia el mensaje reportado tal como está ahora, también si está
// borrado. Si no existe en ese canal o lo escribió quien reporta, la copia es
// inválida: el reporte sigue pendiente y el moderador ve "Mensaje no
// encontrado". Un error de Mongo no es un mensaje inexistente: se devuelve
// para que se reintente.
func takeSnapshot(ctx context.Context, messages SnapshotMessages, event pubsub.Envelope, data ReportCreated) (domain.ReportSnapshot, error) {
	reportID, err := canonicalID(event, "reportId", data.ReportID)
	if err != nil {
		return domain.ReportSnapshot{}, err
	}
	serverID, err := canonicalID(event, "serverId", data.ServerID)
	if err != nil {
		return domain.ReportSnapshot{}, err
	}
	reporterID, err := canonicalID(event, "reporterId", data.ReporterID)
	if err != nil {
		return domain.ReportSnapshot{}, err
	}
	messageID, err := canonicalID(event, "targetId", data.TargetID)
	if err != nil {
		return domain.ReportSnapshot{}, err
	}
	if data.ChannelID == nil {
		return domain.ReportSnapshot{}, pubsub.Permanent(fmt.Errorf("event %s (%s): a message report without channelId", event.EventID, event.EventType))
	}
	channelID, err := canonicalID(event, "channelId", *data.ChannelID)
	if err != nil {
		return domain.ReportSnapshot{}, err
	}

	snapshot := domain.ReportSnapshot{
		ReportID:   reportID,
		ServerID:   serverID,
		ChannelID:  channelID,
		MessageID:  messageID,
		CapturedAt: time.Now().UTC().Truncate(time.Millisecond),
	}
	msg, err := messages.Find(ctx, channelID, messageID)
	switch {
	case errors.Is(err, domain.ErrMessageNotFound) || (err == nil && msg.ServerID != serverID):
		snapshot.Status = domain.SnapshotInvalid
		snapshot.InvalidReason = domain.SnapshotInvalidNotFound
		return snapshot, nil
	case err != nil:
		return domain.ReportSnapshot{}, fmt.Errorf("find reported message %s: %w", messageID, err)
	case msg.AuthorID == reporterID:
		snapshot.Status = domain.SnapshotInvalid
		snapshot.InvalidReason = domain.SnapshotInvalidOwnMessage
		return snapshot, nil
	}

	createdAt := msg.CreatedAt
	snapshot.Status = domain.SnapshotCaptured
	snapshot.AuthorID = msg.AuthorID
	snapshot.Content = msg.Content
	// Un mensaje puede ser solo un adjunto: sin esto el moderador no vería qué
	// se reportó.
	snapshot.Attachments = msg.Attachments
	snapshot.CreatedAt = &createdAt
	snapshot.EditedAt = msg.EditedAt
	snapshot.DeletedAt = msg.DeletedAt
	return snapshot, nil
}
