package transport

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// Authorization es lo que MessageSendHandler necesita de la proyección
// local de autorización (SCRUM-137). *repository.ProjectionStore la
// implementa.
type Authorization interface {
	// Channel devuelve domain.ErrChannelNotFound si el canal no existe o
	// está borrado.
	Channel(ctx context.Context, channelID string) (domain.Channel, error)
	IsActiveMember(ctx context.Context, serverID, userID string) (bool, error)
	// MemberPermissions devuelve el bitmask resuelto por community, o 0 si
	// todavía no llegó ningún permissions_changed para ese miembro.
	MemberPermissions(ctx context.Context, serverID, userID string) (int64, error)
}

// MessageStore es lo que MessageSendHandler necesita de la persistencia.
// *repository.MessageStore lo implementa.
type MessageStore interface {
	Create(ctx context.Context, msg domain.Message) (stored domain.Message, created bool, err error)
}

// MessagePublisher es lo que MessageSendHandler necesita del bus.
// *bus.Publisher lo implementa.
type MessagePublisher interface {
	PublishMessageSent(ctx context.Context, msg bus.MessageSent, correlationID string) error
}

// MessageSendHandler es el realtime.MessageSendHandler de producción. Para
// cada MessageSendFrame que ya pasó CA2/CA4: autoriza (CA3, SCRUM-137),
// persiste, ackea al emisor y publica chat.message.sent, en ese orden
// (protocolo-tiempo-real.md, "Ciclo de vida de un MessageSendFrame").
//
// No lleva timeout propio: las lecturas y el insert en Mongo están acotados
// por el CSOT del cliente (MONGO_OPERATION_TIMEOUT) y el publish por el
// PublishTimeout del cliente de pubsub.
type MessageSendHandler struct {
	auth      Authorization
	store     MessageStore
	publisher MessagePublisher
	logger    *slog.Logger
}

// NewMessageSendHandler arma el handler.
func NewMessageSendHandler(auth Authorization, store MessageStore, publisher MessagePublisher, logger *slog.Logger) *MessageSendHandler {
	return &MessageSendHandler{auth: auth, store: store, publisher: publisher, logger: logger}
}

// HandleMessageSend implementa realtime.MessageSendHandler.
func (h *MessageSendHandler) HandleMessageSend(ctx context.Context, reply realtime.Replier, userID string, frame realtime.MessageSendFrame, correlationID string) {
	log := h.logger.With(
		"correlationId", correlationID,
		"channelId", frame.ChannelID,
		"clientMessageId", frame.ClientMessageID,
	)

	channel, code := h.authorize(ctx, log, frame.ChannelID, userID)
	if code != "" {
		reply.Error(code, correlationID)
		return
	}

	msg := domain.NewMessage(domain.Message{
		ChannelID:       frame.ChannelID,
		ServerID:        channel.ServerID,
		AuthorID:        userID,
		Content:         frame.Content,
		ClientMessageID: frame.ClientMessageID,
	}, time.Now())

	// Se persiste ANTES de publicar: si Mongo falla, el mensaje se rechaza
	// y no sale nada al bus (PLAN-SPRINT-1 §3.4).
	stored, created, err := h.store.Create(ctx, msg)
	if err != nil {
		log.Error("persist message failed", "error", err)
		reply.Error(realtime.ErrorCodeInternal, correlationID)
		return
	}

	reply.Ack(realtime.MessageAckFrame{
		ClientMessageID: stored.ClientMessageID,
		MessageID:       stored.ID,
		CreatedAt:       stored.CreatedAt,
	})

	if !created {
		// Reenvío de un clientMessageId que ya estaba: se contesta con el
		// ack del original y no se vuelve a publicar. El envío original ya
		// publicó su chat.message.sent, y otro evento con eventId nuevo
		// para el mismo mensaje no lo deduplicaría ningún consumer.
		log.Info("duplicated message.send, acked with the original", "messageId", stored.ID)
		return
	}

	if err := h.publisher.PublishMessageSent(ctx, messageSentEvent(stored), correlationID); err != nil {
		// El mensaje ya está persistido y ackeado, así que no hay nada que
		// contestarle al emisor. Queda guardado pero sin fan-out: es el
		// costo aceptado de no tener eco local (PLAN-SPRINT-1 §3.5), y el
		// historial de SCRUM-46 lo recupera.
		log.Error("publish chat.message.sent failed", "messageId", stored.ID, "error", err)
		return
	}

	log.Info("message sent", "messageId", stored.ID)
}

// authorize aplica CA3 contra la proyección local: ser miembro activo del
// servidor dueño del canal y tener SEND_MESSAGES ahí (ADR-0011). Devuelve el
// código de ErrorFrame a contestar, o vacío si el usuario puede escribir.
//
// El permiso se chequea acá y no solo en la interfaz: esconder la caja de
// mensaje evita el error, no la acción. Sin este chequeo una trama armada a
// mano escribe igual.
//
// Los permisos del CP2 son por servidor, así que la respuesta vale para todos
// los canales del servidor. Los permisos por canal (ADR-0012, SCRUM-66)
// cambiarían la lectura por channelOverrides[channelID] ?? permissions, sin
// cambiar el resto de esta función.
func (h *MessageSendHandler) authorize(ctx context.Context, log *slog.Logger, channelID, userID string) (domain.Channel, string) {
	channel, err := h.auth.Channel(ctx, channelID)
	if errors.Is(err, domain.ErrChannelNotFound) {
		return domain.Channel{}, realtime.ErrorCodeChannelNotFound
	}
	if err != nil {
		log.Error("read channel projection failed", "error", err)
		return domain.Channel{}, realtime.ErrorCodeInternal
	}

	member, err := h.auth.IsActiveMember(ctx, channel.ServerID, userID)
	if err != nil {
		log.Error("read membership projection failed", "serverId", channel.ServerID, "error", err)
		return domain.Channel{}, realtime.ErrorCodeInternal
	}
	if !member {
		return domain.Channel{}, realtime.ErrorCodeForbidden
	}

	permissions, err := h.auth.MemberPermissions(ctx, channel.ServerID, userID)
	if err != nil {
		log.Error("read member permissions failed", "serverId", channel.ServerID, "error", err)
		return domain.Channel{}, realtime.ErrorCodeInternal
	}
	if !domain.HasPermission(permissions, domain.PermissionSendMessages) {
		return domain.Channel{}, realtime.ErrorCodeForbidden
	}
	return channel, ""
}

func messageSentEvent(m domain.Message) bus.MessageSent {
	return bus.MessageSent{
		MessageID:       m.ID,
		ChannelID:       m.ChannelID,
		ServerID:        m.ServerID,
		AuthorID:        m.AuthorID,
		Content:         m.Content,
		CreatedAt:       m.CreatedAt,
		ClientMessageID: m.ClientMessageID,
	}
}
