package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// Broadcaster empuja un payload a las conexiones de esta instancia
// suscriptas a un servidor. *realtime.Hub lo implementa.
type Broadcaster interface {
	Broadcast(serverID string, payload []byte)
}

// UserSender empuja un payload a todas las conexiones de un usuario en esta
// instancia, sin importar a qué servidores esté suscripto. *realtime.Hub lo
// implementa.
type UserSender interface {
	SendToUser(userID string, payload []byte)
}

// MessageFanout es lo que el consumer de chat.message.sent necesita del hub:
// el broadcast por servidor del message.created y, para las menciones
// (SCRUM-47), el envío a un usuario. *realtime.Hub lo implementa.
type MessageFanout interface {
	Broadcaster
	UserSender
}

// SubscribeMessageSent registra el consumer de chat.message.sent de esta
// instancia y no bloquea: vive hasta que se cancela ctx o se cierra el
// cliente del bus.
//
// Usa una cola POR INSTANCIA, no compartida, a propósito. Cada instancia
// tiene conectados clientes distintos, así que cada una tiene que enterarse
// de todos los mensajes; con una cola compartida el mensaje le llegaría a
// una sola instancia y los clientes de las demás no verían nada, sin error
// ni log (discordia-docs/arquitectura/eventos.md).
//
// Ese consumer no toca ninguna base: reenviar por WebSocket es idempotente
// para el estado del servidor (el cliente deduplica por messageId) y un
// evento repetido no rompe nada, así que no necesita más idempotencia que
// esa.
func SubscribeMessageSent(ctx context.Context, bus pubsub.Bus, out MessageFanout, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue:       pubsub.PerInstanceQueue(),
		BindingKeys: []string{EventMessageSent},
	}
	if err := bus.Subscribe(ctx, spec, messageSentHandler(out, logger, mentionFrame)); err != nil {
		return fmt.Errorf("subscribe to %s: %w", EventMessageSent, err)
	}
	return nil
}

// mentionEncoder arma el aviso de mención de un mensaje. Es un parámetro del
// handler para que un test pueda hacerlo fallar: con mentionFrame no pasa,
// porque sus campos son los del message.created, que ya se codificó.
type mentionEncoder func(MessageSent) ([]byte, error)

func messageSentHandler(out MessageFanout, logger *slog.Logger, encodeMention mentionEncoder) pubsub.Handler {
	return func(_ context.Context, event pubsub.Envelope) error {
		var msg MessageSent
		if err := event.UnmarshalData(&msg); err != nil {
			// Un payload que no parsea no se arregla reintentando.
			return pubsub.Permanent(err)
		}
		if msg.ChannelID == "" || msg.ServerID == "" {
			return pubsub.Permanent(fmt.Errorf("event %s has no channelId or serverId", event.EventID))
		}

		attachments := make([]realtime.AttachmentFrame, len(msg.Attachments))
		for i, a := range msg.Attachments {
			attachments[i] = realtime.AttachmentFrame{URL: a.URL, Filename: a.Filename, ContentType: a.ContentType}
		}
		frame, err := json.Marshal(realtime.MessageCreatedFrame{
			Type:            realtime.FrameTypeMessageCreated,
			MessageID:       msg.MessageID,
			ChannelID:       msg.ChannelID,
			ServerID:        msg.ServerID,
			AuthorID:        msg.AuthorID,
			Content:         msg.Content,
			CreatedAt:       msg.CreatedAt,
			ClientMessageID: msg.ClientMessageID,
			Attachments:     attachments,
			Mentions:        normalizedMentions(msg.Mentions),
		})
		if err != nil {
			return pubsub.Permanent(fmt.Errorf("encode message.created frame: %w", err))
		}

		// Las conexiones se suscriben por servidor (ver realtime.Hub): el
		// frame le llega a todos los miembros conectados del servidor y
		// cada cliente filtra por channelId.
		out.Broadcast(msg.ServerID, frame)

		// El aviso se arma recién después de mandar el mensaje: si fallara,
		// se pierde solo el aviso y no el mensaje. Tampoco se devuelve el
		// error: el mensaje ya salió, y reintentar lo mandaría de nuevo. El
		// contador de menciones no depende de este aviso: el cliente lo vuelve
		// a pedir al recargar (GET /users/me/unread).
		mention, err := encodeMention(msg)
		if err != nil {
			logger.Error("mention notification dropped",
				"eventId", event.EventID,
				"correlationId", event.CorrelationID,
				"messageId", msg.MessageID,
				"error", err,
			)
			mention = nil
		}
		// El aviso sale después del mensaje, para que el cliente ya lo tenga
		// cuando le llega (SCRUM-47). Con @everyone va por servidor, que ya
		// llega solo a quienes tienen VIEW_CHANNEL, y el cliente descarta el
		// suyo si es el autor. Si no, va a cada usuario que hay que avisar,
		// que ya resolvió la instancia que guardó el mensaje: acá no se
		// consulta nada. Un usuario que no está conectado a esta instancia no
		// tiene sockets acá, y SendToUser no hace nada.
		switch {
		case mention == nil:
		case msg.Mentions.Everyone:
			out.Broadcast(msg.ServerID, mention)
		default:
			for _, userID := range msg.MentionedUserIDs {
				out.SendToUser(userID, mention)
			}
		}
		// Info y no Debug: es el otro extremo de "message sent" (la
		// instancia que recibió el envío), y el correlationId en los logs de
		// las dos es lo que permite seguir un mensaje entre instancias.
		logger.Info("message fanned out",
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
			"channelId", msg.ChannelID,
		)
		return nil
	}
}

// mentionFrame arma el MentionFrame de un mensaje nuevo, o nil si no hay a
// quién avisar. Un chat.message.sent publicado antes de SCRUM-47 no trae
// menciones y no avisa a nadie.
func mentionFrame(msg MessageSent) ([]byte, error) {
	if !msg.Mentions.Everyone && len(msg.MentionedUserIDs) == 0 {
		return nil, nil
	}
	payload, err := json.Marshal(realtime.MentionFrame{
		Type:      realtime.FrameTypeMention,
		MessageID: msg.MessageID,
		ChannelID: msg.ChannelID,
		ServerID:  msg.ServerID,
		AuthorID:  msg.AuthorID,
		CreatedAt: msg.CreatedAt,
	})
	if err != nil {
		return nil, fmt.Errorf("encode mention frame: %w", err)
	}
	return payload, nil
}

// normalizedMentions devuelve m con las dos listas no nil: el contrato pide []
// y no null, también para un evento publicado antes de SCRUM-47, que no las
// traía.
func normalizedMentions(m realtime.Mentions) realtime.Mentions {
	if m.UserIDs == nil {
		m.UserIDs = []string{}
	}
	if m.RoleIDs == nil {
		m.RoleIDs = []string{}
	}
	return m
}
