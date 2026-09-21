package transport

import (
	"context"
	"log/slog"
	"time"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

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

// MessageSendHandler es el realtime.MessageSendHandler de producción
// (SCRUM-135). Para cada MessageSendFrame ya validado: persiste, ackea al
// emisor y publica chat.message.sent, en ese orden
// (protocolo-tiempo-real.md, "Ciclo de vida de un MessageSendFrame").
//
// No lleva timeout propio: el insert en Mongo está acotado por el CSOT del
// cliente (MONGO_OPERATION_TIMEOUT) y el publish por el PublishTimeout del
// cliente de pubsub.
type MessageSendHandler struct {
	store     MessageStore
	publisher MessagePublisher
	logger    *slog.Logger
}

// NewMessageSendHandler arma el handler sobre store y publisher.
func NewMessageSendHandler(store MessageStore, publisher MessagePublisher, logger *slog.Logger) *MessageSendHandler {
	return &MessageSendHandler{store: store, publisher: publisher, logger: logger}
}

// HandleMessageSend implementa realtime.MessageSendHandler.
func (h *MessageSendHandler) HandleMessageSend(ctx context.Context, reply realtime.Replier, userID string, frame realtime.MessageSendFrame, correlationID string) {
	msg := domain.NewMessage(domain.Message{
		ChannelID: frame.ChannelID,
		// ServerID queda vacío hasta SCRUM-137: el frame solo trae
		// channelId, y el serverId sale de la proyección local de canales.
		AuthorID:        userID,
		Content:         frame.Content,
		ClientMessageID: frame.ClientMessageID,
	}, time.Now())

	log := h.logger.With(
		"correlationId", correlationID,
		"channelId", msg.ChannelID,
		"clientMessageId", msg.ClientMessageID,
	)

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
