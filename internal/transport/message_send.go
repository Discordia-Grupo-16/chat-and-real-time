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

// BannedWordChecker checks the prohibited-word projection for a server.
type BannedWordChecker interface {
	ContainsBannedWord(ctx context.Context, serverID, content string) (bool, error)
}

// MessageSendHandler es el realtime.MessageSendHandler de producción. Para
// cada MessageSendFrame que ya pasó CA2/CA4: autoriza (CA3, SCRUM-137),
// comprueba la moderación del servidor, persiste, ackea al emisor y publica
// chat.message.sent, en ese orden
// (protocolo-tiempo-real.md, "Ciclo de vida de un MessageSendFrame").
//
// No lleva timeout propio: las lecturas y el insert en Mongo están acotados
// por el CSOT del cliente (MONGO_OPERATION_TIMEOUT) y el publish por el
// PublishTimeout del cliente de pubsub.
type MessageSendHandler struct {
	auth        Authorization
	store       MessageStore
	publisher   MessagePublisher
	logger      *slog.Logger
	readStates  ReadAdvancer
	mentions    MentionResolver
	bannedWords BannedWordChecker
}

// ReadAdvancer es lo que el envío necesita del estado de lectura: dejar leído
// el canal hasta el mensaje que el usuario acaba de mandar. *repository.ReadStateStore
// lo implementa.
type ReadAdvancer interface {
	Advance(ctx context.Context, state domain.ReadState) (domain.ReadState, bool, error)
}

// MessageSendOption configura un MessageSendHandler.
type MessageSendOption interface {
	applyMessageSend(*MessageSendHandler)
}

type messageSendOptionFunc func(*MessageSendHandler)

func (f messageSendOptionFunc) applyMessageSend(h *MessageSendHandler) { f(h) }

type BannedWordsOption struct {
	checker BannedWordChecker
}

func (o BannedWordsOption) applyMessageSend(h *MessageSendHandler) { h.bannedWords = o.checker }
func (o BannedWordsOption) applyEdit(c *editConfig)                { c.bannedWords = o.checker }

// WithReadStates hace que cada mensaje enviado deje leído el canal para su
// autor (SCRUM-75). Sin esta opción el envío no toca el estado de lectura.
func WithReadStates(advancer ReadAdvancer) MessageSendOption {
	return messageSendOptionFunc(func(h *MessageSendHandler) { h.readStates = advancer })
}

// WithMentions hace que el envío resuelva las menciones del mensaje contra la
// proyección (SCRUM-47). Sin esta opción las menciones están apagadas: el
// mensaje se guarda sin ninguna y no se avisa a nadie.
func WithMentions(resolver MentionResolver) MessageSendOption {
	return messageSendOptionFunc(func(h *MessageSendHandler) { h.mentions = resolver })
}

// WithBannedWords rejects messages containing a word prohibited for the server,
// both when sending and when editing.
func WithBannedWords(checker BannedWordChecker) BannedWordsOption {
	return BannedWordsOption{checker: checker}
}

// NewMessageSendHandler arma el handler.
func NewMessageSendHandler(auth Authorization, store MessageStore, publisher MessagePublisher, logger *slog.Logger, opts ...MessageSendOption) *MessageSendHandler {
	h := &MessageSendHandler{auth: auth, store: store, publisher: publisher, logger: logger}
	for _, opt := range opts {
		opt.applyMessageSend(h)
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

	channel, author, code := h.authorize(ctx, log, frame.ChannelID, userID)
	if code != "" {
		reply.Error(code, correlationID)
		return
	}

	if h.bannedWords != nil {
		contains, err := h.bannedWords.ContainsBannedWord(ctx, channel.ServerID, frame.Content)
		if err != nil {
			log.Error("check banned words failed", "error", err)
			reply.Error(realtime.ErrorCodeInternal, correlationID)
			return
		}
		if contains {
			reply.Error(realtime.ErrorCodeBannedWord, correlationID)
			return
		}
	}
	attachments := make([]domain.Attachment, len(frame.Attachments))
	for i, a := range frame.Attachments {
		attachments[i] = domain.Attachment{URL: a.URL, Filename: a.Filename, ContentType: a.ContentType}
	}

	// Las menciones se resuelven antes de guardar: lo que queda en el mensaje
	// es lo que el autor podía mencionar en este momento, y un mensaje con
	// demasiadas no se guarda (SCRUM-47).
	mentions, notify, err := resolveMentions(ctx, h.mentions, channel.ServerID, author, userID, frame.Content)
	switch {
	case errors.Is(err, domain.ErrTooManyMentions):
		reply.Error(realtime.ErrorCodeTooManyMentions, correlationID)
		return
	case err != nil:
		log.Error("resolve mentions failed", "error", err)
		reply.Error(realtime.ErrorCodeInternal, correlationID)
		return
	}

	msg := domain.NewMessage(domain.Message{
		ChannelID:       frame.ChannelID,
		ServerID:        channel.ServerID,
		AuthorID:        userID,
		Content:         frame.Content,
		ClientMessageID: frame.ClientMessageID,
		Attachments:     attachments,
		Mentions:        mentions,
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
		Mentions:        toMentionsPayload(stored.Mentions),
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

	if err := h.publisher.PublishMessageSent(ctx, messageSentEvent(stored, notify), correlationID); err != nil {
		// El mensaje ya está persistido y ackeado, así que no hay nada que
		// contestarle al emisor. Queda guardado pero sin fan-out: es el
		// costo aceptado de no tener eco local (PLAN-SPRINT-1 §3.5), y el
		// historial de SCRUM-46 lo recupera.
		log.Error("publish chat.message.sent failed", "messageId", stored.ID, "error", err)
		return
	}

	log.Info("message sent", "messageId", stored.ID)
}

// authorize aplica CA3 con access.AuthorizeChannelMember: ser miembro activo del
// servidor dueño del canal y tener SEND_MESSAGES ahí (ADR-0011), y no estar
// silenciado (SCRUM-71). Devuelve el código de ErrorFrame a contestar, o vacío
// si el usuario puede escribir. El orden es CHANNEL_NOT_FOUND, FORBIDDEN
// (membresía, permiso o suspensión) y MUTED: quien no puede escribir de todos
// modos no se entera de que además está silenciado.
//
// El permiso se chequea acá y no solo en la interfaz: esconder la caja de
// mensaje evita el error, no la acción. Sin este chequeo una trama armada a
// mano escribe igual.
func (h *MessageSendHandler) authorize(ctx context.Context, log *slog.Logger, channelID, userID string) (domain.Channel, domain.MemberAccess, string) {
	channel, member, err := access.AuthorizeChannelMember(ctx, h.auth, channelID, userID, domain.PermissionSendMessages)
	switch {
	case errors.Is(err, domain.ErrChannelNotFound):
		return domain.Channel{}, domain.MemberAccess{}, realtime.ErrorCodeChannelNotFound
	case errors.Is(err, access.ErrForbidden):
		return domain.Channel{}, domain.MemberAccess{}, realtime.ErrorCodeForbidden
	case err != nil:
		log.Error("authorize channel failed", "error", err)
		return domain.Channel{}, domain.MemberAccess{}, realtime.ErrorCodeInternal
	}

	suspended, err := h.auth.IsServerSuspended(ctx, channel.ServerID)
	if err != nil {
		log.Error("read server suspension failed", "error", err)
		return domain.Channel{}, domain.MemberAccess{}, realtime.ErrorCodeInternal
	}
	if suspended {
		return domain.Channel{}, domain.MemberAccess{}, realtime.ErrorCodeForbidden
	}
	if member.IsMuted(time.Now()) {
		return domain.Channel{}, domain.MemberAccess{}, realtime.ErrorCodeMuted
	}
	return channel, member, ""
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

func messageSentEvent(m domain.Message, notify []string) bus.MessageSent {
	attachments := make([]bus.Attachment, len(m.Attachments))
	for i, a := range m.Attachments {
		attachments[i] = bus.Attachment{URL: a.URL, Filename: a.Filename, ContentType: a.ContentType}
	}
	if notify == nil {
		notify = []string{}
	}
	return bus.MessageSent{
		MessageID:        m.ID,
		ChannelID:        m.ChannelID,
		ServerID:         m.ServerID,
		AuthorID:         m.AuthorID,
		Content:          m.Content,
		CreatedAt:        m.CreatedAt,
		ClientMessageID:  m.ClientMessageID,
		Attachments:      attachments,
		Mentions:         toMentionsPayload(m.Mentions),
		MentionedUserIDs: notify,
	}
}
