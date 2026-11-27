package transport

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/google/uuid"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/problem"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// ReactionStore es lo que el PUT y el DELETE de una reacción necesitan de la
// persistencia. *repository.MessageStore lo implementa.
type ReactionStore interface {
	AddReaction(ctx context.Context, channelID, messageID, emoji, userID string) (msg domain.Message, changed bool, err error)
	RemoveReaction(ctx context.Context, channelID, messageID, emoji, userID string) (msg domain.Message, changed bool, err error)
}

// ReactionPublisher es lo que el PUT y el DELETE de una reacción necesitan del
// bus. *bus.Publisher lo implementa.
type ReactionPublisher interface {
	PublishMessageReactionsUpdated(ctx context.Context, update bus.MessageReactionsUpdated, correlationID string) error
}

// AddReaction atiende PUT /channels/{channelId}/messages/{messageId}/reactions/{emoji}
// (SCRUM-49, CA1 y CA3).
//
// Pide VIEW_CHANNEL y ADD_REACTIONS, y que el servidor no esté suspendido: una
// reacción es contenido nuevo, como un mensaje. El toggle del CA2 lo resuelve el
// cliente, que manda PUT o DELETE según si ya reaccionó.
func AddReaction(auth Authorization, store ReactionStore, publisher ReactionPublisher, logger *slog.Logger) http.HandlerFunc {
	return reactionHandler(reactionOp{
		allowed:         domain.CanAddReaction,
		forbidden:       "no tenés permiso para reaccionar en este canal",
		blockSuspension: true,
		apply:           store.AddReaction,
		failure:         "add reaction failed",
	}, auth, publisher, logger)
}

// RemoveReaction atiende DELETE /channels/{channelId}/messages/{messageId}/reactions/{emoji}
// (SCRUM-49, CA2). Solo quita la reacción del propio usuario.
//
// No pide ADD_REACTIONS ni mira la suspensión del servidor: como borrar un
// mensaje propio, retirar lo que uno puso tiene que poder hacerse siempre.
func RemoveReaction(auth Authorization, store ReactionStore, publisher ReactionPublisher, logger *slog.Logger) http.HandlerFunc {
	return reactionHandler(reactionOp{
		allowed:   domain.CanRemoveReaction,
		forbidden: "no tenés permiso para ver este canal",
		apply:     store.RemoveReaction,
		failure:   "remove reaction failed",
	}, auth, publisher, logger)
}

// reactionOp es lo que distingue agregar de quitar. El resto del recorrido es
// el mismo.
type reactionOp struct {
	allowed         func(domain.MemberAccess) bool
	forbidden       string
	blockSuspension bool
	apply           func(ctx context.Context, channelID, messageID, emoji, userID string) (domain.Message, bool, error)
	failure         string
}

// reactionHandler sigue el orden del contrato: identidad e ids (401/400), canal
// (404), membresía, permisos y suspensión (403), emoji (400) y, en la misma
// escritura, mensaje (404) y tope de emojis (409). Así un 403 nunca depende del
// emoji, y quien no ve el canal no puede averiguar si un mensaje existe.
//
// Si la reacción ya estaba (PUT) o no estaba (DELETE), responde 200 con el
// estado vigente y no publica: un doble click o un reintento no avisan dos
// veces.
func reactionHandler(op reactionOp, auth Authorization, publisher ReactionPublisher, logger *slog.Logger) http.HandlerFunc {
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
		if !op.allowed(member) {
			problem.Forbidden(w, r, op.forbidden)
			return
		}
		if op.blockSuspension {
			suspended, err := auth.IsServerSuspended(r.Context(), channel.ServerID)
			if err != nil {
				fail("read server suspension failed", err)
				return
			}
			if suspended {
				problem.Forbidden(w, r, "el servidor está suspendido")
				return
			}
		}

		// PathValue ya viene sin el percent-encoding del path.
		emoji := r.PathValue("emoji")
		if !domain.ValidEmoji(emoji) {
			problem.BadRequest(w, r, "emoji tiene que ser un único emoji Unicode")
			return
		}

		msg, changed, err := op.apply(r.Context(), channelID, messageID, emoji, userID)
		switch {
		case err == nil:
		case errors.Is(err, domain.ErrMessageNotFound):
			problem.NotFound(w, r, "mensaje no encontrado en este canal")
			return
		case errors.Is(err, domain.ErrTooManyReactions):
			problem.Write(w, r, http.StatusConflict, "Demasiadas reacciones",
				"el mensaje ya tiene reacciones con el máximo de emojis distintos")
			return
		default:
			fail(op.failure, err)
			return
		}

		reactions := toReactionPayload(msg.Reactions)
		if changed {
			// Sin la cancelación del pedido, como en la edición: si el cliente
			// corta justo después de guardar, los demás igual tienen que
			// enterarse. Un fallo se loguea y el pedido responde igual: la
			// reacción ya está guardada y quien se la pierda la ve al recargar.
			event := bus.MessageReactionsUpdated{
				MessageID:        msg.ID,
				ChannelID:        msg.ChannelID,
				ServerID:         msg.ServerID,
				Reactions:        reactions,
				ReactionsVersion: msg.ReactionsVersion,
			}
			if err := publisher.PublishMessageReactionsUpdated(context.WithoutCancel(r.Context()), event, correlationID); err != nil {
				logger.Error("publish chat.message.reactions-updated failed",
					"channelId", channelID, "messageId", messageID, "correlationId", correlationID, "error", err)
			}
		}
		writeJSON(w, map[string]any{"data": reactionsResponse{
			MessageID:        msg.ID,
			Reactions:        reactions,
			ReactionsVersion: msg.ReactionsVersion,
		}})
	}
}

// reactionsResponse es el schema MessageReactions del contrato.
type reactionsResponse struct {
	MessageID        string              `json:"messageId"`
	Reactions        []realtime.Reaction `json:"reactions"`
	ReactionsVersion int64               `json:"reactionsVersion"`
}

// toReactionPayload pasa las reacciones del dominio a la forma del contrato.
// Nunca devuelve nil: un mensaje sin reacciones viaja con [] y no con null.
func toReactionPayload(reactions []domain.Reaction) []realtime.Reaction {
	out := make([]realtime.Reaction, len(reactions))
	for i, r := range reactions {
		out[i] = realtime.Reaction{Emoji: r.Emoji, UserIDs: r.UserIDs}
	}
	return out
}
