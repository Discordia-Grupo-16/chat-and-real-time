package realtime

import "context"

// MessageSendHandler procesa un MessageSendFrame que ya pasó CA2 y CA4 (y,
// cuando exista la proyección de SCRUM-137, CA3). SCRUM-135 lo implementa:
// persistir en Mongo, ackear al emisor con MessageAckFrame y publicar
// chat.message.sent. correlationID identifica esta acción de punta a punta
// (SCRUM-141); lo genera Conn porque el gateway copia frames sin
// interpretarlos, así que no hay uno por mensaje del lado del transporte.
//
// Se llama desde readPump, sincrónicamente: bloquear acá preserva el orden
// de los mensajes de un mismo emisor (PLAN-SPRINT-1 §3.1), así que la
// implementación real no debería hacer I/O lento sin su propio timeout.
type MessageSendHandler interface {
	HandleMessageSend(ctx context.Context, userID string, frame MessageSendFrame, correlationID string)
}

// noopMessageSendHandler es el default de NewConn hasta que exista SCRUM-135:
// una conexión sin handler explícito valida y rechaza, pero un mensaje
// válido no persiste ni se propaga a nadie todavía.
type noopMessageSendHandler struct{}

func (noopMessageSendHandler) HandleMessageSend(context.Context, string, MessageSendFrame, string) {}
