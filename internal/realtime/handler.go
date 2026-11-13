package realtime

import "context"

// MessageSendHandler procesa un MessageSendFrame que ya pasó CA2 y CA4 (y,
// cuando exista la proyección de SCRUM-137, CA3). La implementación de
// producción es transport.MessageSendHandler (SCRUM-135): persiste en
// Mongo, ackea al emisor por reply y publica chat.message.sent.
// correlationID identifica esta acción de punta a punta (SCRUM-141); lo
// genera Conn porque el gateway copia frames sin interpretarlos, así que no
// hay uno por mensaje del lado del transporte.
//
// Se llama desde readPump, sincrónicamente: bloquear acá preserva el orden
// de los mensajes de un mismo emisor (PLAN-SPRINT-1 §3.1), así que la
// implementación real no debería hacer I/O lento sin su propio timeout.
type MessageSendHandler interface {
	HandleMessageSend(ctx context.Context, reply Replier, userID string, frame MessageSendFrame, correlationID string)
}

// Replier le contesta al socket que mandó el MessageSendFrame, y solo a ese:
// nada de lo que pasa por acá viaja por el bus. Conn lo implementa sobre
// Hub.SendToConn, igual que los ErrorFrame de validación.
type Replier interface {
	// Ack manda un MessageAckFrame. El `type` lo completa el Replier.
	Ack(ack MessageAckFrame)

	// Error manda un ErrorFrame sin details: INTERNAL_ERROR hoy, y
	// CHANNEL_NOT_FOUND / FORBIDDEN cuando llegue SCRUM-137.
	Error(code, correlationID string)
}

// ConnectHandler arma las suscripciones iniciales de una conexión recién
// abierta: en producción (transport.SubscriptionsOnConnect), a los mensajes de
// los servidores donde userID es miembro activo con VIEW_CHANNEL, y a los
// avisos de todos los servidores donde es miembro activo (ADR-0019).
// Corre una vez, después de registrar la conexión y antes de leer frames.
// Si devuelve error, la conexión se cierra con 1011.
type ConnectHandler interface {
	HandleConnect(ctx context.Context, subs Subscriber, userID string) error
}

// Subscriber suscribe a la conexión que se está abriendo.
type Subscriber interface {
	// Subscribe suscribe la conexión a los mensajes del servidor.
	Subscribe(serverID string)
	// SubscribeNotices la suscribe a los avisos de UI del servidor.
	SubscribeNotices(serverID string)
}

// noopMessageSendHandler es el default de NewConn cuando no se pasa
// WithMessageSendHandler: la conexión valida y rechaza, pero un mensaje
// válido no se contesta ni se propaga a nadie. Lo usan los tests del hub
// que no necesitan un handler.
type noopMessageSendHandler struct{}

func (noopMessageSendHandler) HandleMessageSend(context.Context, Replier, string, MessageSendFrame, string) {
}
