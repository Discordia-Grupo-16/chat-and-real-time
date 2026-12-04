package transport

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/access"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/problem"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// MessageEditStore es lo que el PATCH necesita de la persistencia.
// *repository.MessageStore lo implementa.
type MessageEditStore interface {
	Edit(ctx context.Context, channelID, messageID, authorID, content string, mentions domain.Mentions, now time.Time) (msg domain.Message, changed bool, err error)
}

// MessageEditPublisher es lo que el PATCH necesita del bus para avisarles a
// todas las instancias. *bus.Publisher lo implementa.
type MessageEditPublisher interface {
	PublishMessageUpdated(ctx context.Context, msg bus.MessageUpdated, correlationID string) error
}

// EditOption configura EditMessage.
type EditOption interface {
	applyEdit(*editConfig)
}

type editOptionFunc func(*editConfig)

func (f editOptionFunc) applyEdit(c *editConfig) { f(c) }

type editConfig struct {
	mentions    MentionResolver
	bannedWords BannedWordChecker
}

// WithEditMentions hace que la edición recalcule las menciones del mensaje
// contra la proyección (SCRUM-47). Sin esta opción las menciones están
// apagadas: una edición deja el mensaje sin ninguna.
func WithEditMentions(resolver MentionResolver) EditOption {
	return editOptionFunc(func(c *editConfig) { c.mentions = resolver })
}

// maxEditBody acota el body del PATCH. El contenido admite 2000 caracteres, de
// hasta 4 bytes cada uno en UTF-8; el resto es el JSON que lo rodea. Un body
// más grande no puede ser un contenido válido.
const maxEditBody = 16 << 10

// EditMessage atiende PATCH /channels/{channelId}/messages/{messageId}
// (SCRUM-44).
//
// El orden de las validaciones es el de los demás endpoints HTTP: identidad y
// ids, canal, membresía y permisos, y recién después el body. Quien no puede
// escribir en el canal recibe 403 sin que se le mire el pedido. Se pide
// SEND_MESSAGES además de VIEW_CHANNEL: a quien le sacaron el permiso de
// escribir no se le deja reescribir lo que ya dijo.
//
// Un miembro silenciado (SCRUM-71) tiene el permiso pero no puede editar hasta
// que termine el silencio: 403 con un detail propio, para que el cliente no
// diga que le falta un permiso que sí tiene. Borrar lo propio no se bloquea.
//
// Que el mensaje exista, no esté borrado y sea del usuario lo resuelve el
// repositorio en la misma escritura (404 y 403), para que no haya una carrera
// entre mirar y escribir.
//
// Si el contenido ya era ese, contesta 200 con el mensaje vigente y no publica:
// no hay nada que contarle a los demás.
func EditMessage(auth Authorization, store MessageEditStore, publisher MessageEditPublisher, maxLength int, logger *slog.Logger, opts ...EditOption) http.HandlerFunc {
	var cfg editConfig
	for _, opt := range opts {
		opt.applyEdit(&cfg)
	}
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

		channel, author, err := access.AuthorizeChannelMember(r.Context(), auth, channelID, userID,
			domain.PermissionViewChannel|domain.PermissionSendMessages)
		switch {
		case err == nil:
		case errors.Is(err, domain.ErrChannelNotFound):
			problem.NotFound(w, r, "canal no encontrado")
			return
		case errors.Is(err, access.ErrForbidden):
			problem.Forbidden(w, r, "no tenés permiso para escribir en este canal")
			return
		default:
			logger.Error("authorize message edit failed", "channelId", channelID, "correlationId", correlationID, "error", err)
			problem.Internal(w, r)
			return
		}
		if author.IsMuted(time.Now()) {
			problem.Forbidden(w, r, "estás silenciado en este servidor: no podés editar mensajes hasta que termine el silencio")
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, maxEditBody)
		var body struct {
			Content string `json:"content"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			problem.BadRequest(w, r, "el body debe ser un JSON con content")
			return
		}
		if reason, ok := realtime.ValidateContent(body.Content, maxLength); !ok {
			problem.BadRequest(w, r, reason)
			return
		}

		if cfg.bannedWords != nil {
			contains, err := cfg.bannedWords.ContainsBannedWord(r.Context(), channel.ServerID, body.Content)
			if err != nil {
				logger.Error("check banned words failed", "channelId", channelID, "messageId", messageID, "correlationId", correlationID, "error", err)
				problem.Internal(w, r)
				return
			}
			if contains {
				problem.BadRequest(w, r, "el mensaje contiene una palabra prohibida en este servidor")
				return
			}
		}

		// Las menciones se recalculan con el contenido nuevo y con los permisos
		// que el autor tiene ahora, con las mismas reglas que al enviar. Editar
		// no avisa a nadie: la lista de a quién avisar se descarta.
		mentions, _, err := resolveMentions(r.Context(), cfg.mentions, channel.ServerID, author, userID, body.Content)
		switch {
		case err == nil:
		case errors.Is(err, domain.ErrTooManyMentions):
			problem.BadRequest(w, r, "un mensaje puede mencionar como máximo a 20 usuarios y 5 roles distintos")
			return
		default:
			logger.Error("resolve mentions failed", "channelId", channelID, "messageId", messageID, "correlationId", correlationID, "error", err)
			problem.Internal(w, r)
			return
		}

		msg, changed, err := store.Edit(r.Context(), channelID, messageID, userID, body.Content, mentions, time.Now())
		switch {
		case err == nil:
		case errors.Is(err, domain.ErrMessageNotFound):
			problem.NotFound(w, r, "mensaje no encontrado en este canal")
			return
		case errors.Is(err, domain.ErrNotMessageAuthor):
			problem.Forbidden(w, r, "solo el autor puede editar un mensaje")
			return
		default:
			logger.Error("edit message failed", "channelId", channelID, "messageId", messageID, "correlationId", correlationID, "error", err)
			problem.Internal(w, r)
			return
		}

		if changed && msg.EditedAt != nil {
			// Sin la cancelación del pedido: si el cliente corta justo después
			// de que se guardó, los demás igual tienen que enterarse. Un fallo
			// se loguea y el PATCH responde igual: la edición ya está guardada
			// y quien se la pierda la ve al recargar el canal.
			event := bus.MessageUpdated{
				MessageID: msg.ID,
				ChannelID: msg.ChannelID,
				ServerID:  msg.ServerID,
				AuthorID:  msg.AuthorID,
				Content:   msg.Content,
				EditedAt:  *msg.EditedAt,
				Mentions:  toMentionsPayload(msg.Mentions),
			}
			if err := publisher.PublishMessageUpdated(context.WithoutCancel(r.Context()), event, correlationID); err != nil {
				logger.Error("publish chat.message.updated failed",
					"channelId", channelID, "messageId", messageID, "correlationId", correlationID, "error", err)
			}
		}
		writeJSON(w, map[string]any{"data": toMessageResponse(msg)})
	}
}
