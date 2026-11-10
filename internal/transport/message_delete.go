package transport

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/problem"
)

// MessageDeleteStore es lo que el DELETE necesita de la persistencia.
// *repository.MessageStore lo implementa.
type MessageDeleteStore interface {
	Find(ctx context.Context, channelID, messageID string) (domain.Message, error)
	SoftDelete(ctx context.Context, channelID, messageID, deletedBy string, now time.Time) (deletedAt time.Time, changed bool, err error)
}

// MessageDeletePublisher es lo que el DELETE necesita del bus.
// *bus.Publisher lo implementa.
type MessageDeletePublisher interface {
	PublishMessageDeleted(ctx context.Context, msg bus.MessageDeleted, correlationID string) error
}

// DeleteMessage atiende DELETE /channels/{channelId}/messages/{messageId}
// (SCRUM-45) y responde 204.
//
// Orden: identidad e ids, canal (404), membresía activa con VIEW_CHANNEL (403),
// mensaje (404) y recién ahí quién puede borrarlo (403). Así quien no ve el
// canal no puede averiguar si un mensaje existe.
//
// Lo borra el autor o quien tenga MANAGE_MESSAGES (domain.CanDelete). Un mensaje
// ya borrado responde 204 sin publicar: un reintento no avisa dos veces.
func DeleteMessage(auth Authorization, store MessageDeleteStore, publisher MessageDeletePublisher, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		userID, ok := requestUser(w, r)
		if !ok {
			return
		}
		correlationID := r.Header.Get("X-Correlation-Id")

		channelUUID, err := uuid.Parse(r.PathValue("channelId"))
		if err != nil {
			problem.BadRequest(w, r, "channelId debe ser un UUID válido")
			return
		}
		messageUUID, err := uuid.Parse(r.PathValue("messageId"))
		if err != nil {
			problem.BadRequest(w, r, "messageId debe ser un UUID válido")
			return
		}
		channelID, messageID := channelUUID.String(), messageUUID.String()

		fail := func(msg string, err error) {
			logger.Error(msg, "channelId", channelID, "messageId", messageID, "correlationId", correlationID, "error", err)
			problem.Internal(w, r)
		}

		channel, err := auth.Channel(r.Context(), channelID)
		if errors.Is(err, domain.ErrChannelNotFound) {
			problem.NotFound(w, r, "canal no encontrado")
			return
		}
		if err != nil {
			fail("read channel projection failed", err)
			return
		}
		member, err := auth.MemberAccess(r.Context(), channel.ServerID, userID)
		if err != nil {
			fail("read membership projection failed", err)
			return
		}
		if !member.Active || !domain.HasPermission(member.Permissions, domain.PermissionViewChannel) {
			problem.Forbidden(w, r, "no tenés permiso para ver este canal")
			return
		}

		msg, err := store.Find(r.Context(), channelID, messageID)
		if errors.Is(err, domain.ErrMessageNotFound) {
			problem.NotFound(w, r, "mensaje no encontrado en este canal")
			return
		}
		if err != nil {
			fail("find message to delete failed", err)
			return
		}
		if !domain.CanDelete(msg, userID, member) {
			problem.Forbidden(w, r, "solo el autor o quien gestiona mensajes puede borrarlo")
			return
		}

		deletedAt, changed, err := store.SoftDelete(r.Context(), channelID, messageID, userID, time.Now())
		if errors.Is(err, domain.ErrMessageNotFound) {
			problem.NotFound(w, r, "mensaje no encontrado en este canal")
			return
		}
		if err != nil {
			fail("delete message failed", err)
			return
		}

		if changed {
			// Sin la cancelación del pedido, como en la edición: si el cliente
			// corta justo después de guardar, los demás igual tienen que
			// enterarse. Un fallo se loguea y el DELETE responde igual: el
			// borrado ya está guardado y quien se lo pierda lo ve al recargar.
			event := bus.MessageDeleted{
				MessageID: msg.ID,
				ChannelID: msg.ChannelID,
				ServerID:  msg.ServerID,
				DeletedAt: deletedAt,
			}
			if err := publisher.PublishMessageDeleted(context.WithoutCancel(r.Context()), event, correlationID); err != nil {
				logger.Error("publish chat.message.deleted failed",
					"channelId", channelID, "messageId", messageID, "correlationId", correlationID, "error", err)
			}
		}
		w.WriteHeader(http.StatusNoContent)
	}
}
