package transport

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/access"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// Authorization es lo que MessageSendHandler necesita de la proyección
// local de autorización (SCRUM-137). *repository.ProjectionStore la
// implementa.
type Authorization = access.Projection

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
	auth       Authorization
	store      MessageStore
	publisher  MessagePublisher
	logger     *slog.Logger
	readStates ReadAdvancer
}

// ReadAdvancer es lo que el envío necesita del estado de lectura: dejar leído
// el canal hasta el mensaje que el usuario acaba de mandar. *repository.ReadStateStore
// lo implementa.
type ReadAdvancer interface {
	Advance(ctx context.Context, state domain.ReadState) (domain.ReadState, bool, error)
}

// MessageSendOption configura un MessageSendHandler.
type MessageSendOption func(*MessageSendHandler)

// WithReadStates hace que cada mensaje enviado deje leído el canal para su
// autor (SCRUM-75). Sin esta opción el envío no toca el estado de lectura.
func WithReadStates(advancer ReadAdvancer) MessageSendOption {
	return func(h *MessageSendHandler) { h.readStates = advancer }
}

// NewMessageSendHandler arma el handler.
func NewMessageSendHandler(auth Authorization, store MessageStore, publisher MessagePublisher, logger *slog.Logger, opts ...MessageSendOption) *MessageSendHandler {
	h := &MessageSendHandler{auth: auth, store: store, publisher: publisher, logger: logger}
	for _, opt := range opts {
		opt(h)
	}
	return h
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

	attachments := make([]domain.Attachment, len(frame.Attachments))
	for i, a := range frame.Attachments {
		attachments[i] = domain.Attachment{URL: a.URL, Filename: a.Filename, ContentType: a.ContentType}
	}
	msg := domain.NewMessage(domain.Message{
		ChannelID:       frame.ChannelID,
		ServerID:        channel.ServerID,
		AuthorID:        userID,
		Content:         frame.Content,
		ClientMessageID: frame.ClientMessageID,
		Attachments:     attachments,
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

	// Después del ack y antes de la rama del reenvío: un reenvío también lo
	// intenta, así que si el avance del envío original falló, este lo repara.
	h.markAuthorRead(ctx, log, stored)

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

// authorize aplica CA3 con access.AuthorizeChannel: ser miembro activo del
// servidor dueño del canal y tener SEND_MESSAGES ahí (ADR-0011). Devuelve el
// código de ErrorFrame a contestar, o vacío si el usuario puede escribir.
//
// El permiso se chequea acá y no solo en la interfaz: esconder la caja de
// mensaje evita el error, no la acción. Sin este chequeo una trama armada a
// mano escribe igual.
func (h *MessageSendHandler) authorize(ctx context.Context, log *slog.Logger, channelID, userID string) (domain.Channel, string) {
	channel, err := access.AuthorizeChannel(ctx, h.auth, channelID, userID, domain.PermissionSendMessages)
	switch {
	case errors.Is(err, domain.ErrChannelNotFound):
		return domain.Channel{}, realtime.ErrorCodeChannelNotFound
	case errors.Is(err, access.ErrForbidden):
		return domain.Channel{}, realtime.ErrorCodeForbidden
	case err != nil:
		log.Error("authorize channel failed", "error", err)
		return domain.Channel{}, realtime.ErrorCodeInternal
	}

	suspended, err := h.auth.IsServerSuspended(ctx, channel.ServerID)
	if err != nil {
		log.Error("read server suspension failed", "error", err)
		return domain.Channel{}, realtime.ErrorCodeInternal
	}
	if suspended {
		return domain.Channel{}, realtime.ErrorCodeForbidden
	}
	return channel, ""
}

// markAuthorRead deja leído el canal hasta el mensaje que el autor acaba de
// mandar, para que lo que escribe desde un dispositivo no le aparezca como no
// leído en los otros. Da por visto lo anterior en el canal: quien escribe tiene
// el canal abierto.
//
// Un fallo no corta el envío: el mensaje ya está guardado y ackeado, y un
// indicador de no leído de más no justifica reportarle un error al emisor.
func (h *MessageSendHandler) markAuthorRead(ctx context.Context, log *slog.Logger, msg domain.Message) {
	if h.readStates == nil {
		return
	}
	_, _, err := h.readStates.Advance(ctx, domain.ReadState{
		UserID:            msg.AuthorID,
		ChannelID:         msg.ChannelID,
		ServerID:          msg.ServerID,
		LastReadMessageID: msg.ID,
		LastReadAt:        msg.CreatedAt,
	})
	if err != nil {
		log.Warn("advance author read state failed", "messageId", msg.ID, "error", err)
	}
}

func messageSentEvent(m domain.Message) bus.MessageSent {
	attachments := make([]bus.Attachment, len(m.Attachments))
	for i, a := range m.Attachments {
		attachments[i] = bus.Attachment{URL: a.URL, Filename: a.Filename, ContentType: a.ContentType}
	}
	return bus.MessageSent{
		MessageID:       m.ID,
		ChannelID:       m.ChannelID,
		ServerID:        m.ServerID,
		AuthorID:        m.AuthorID,
		Content:         m.Content,
		CreatedAt:       m.CreatedAt,
		ClientMessageID: m.ClientMessageID,
		Attachments:     attachments,
	}
}
