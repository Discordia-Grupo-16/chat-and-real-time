package transport

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/gorilla/websocket"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// upgrader acepta cualquier origen: chat nunca se expone directo al
// navegador (ADR-0008 en discordia-docs/adr) — el único caller de este
// endpoint es el gateway, así que el chequeo de Origin de un navegador no
// aplica acá.
var upgrader = websocket.Upgrader{
	CheckOrigin: func(_ *http.Request) bool { return true }, // #nosec G106 -- ver comentario arriba
}

// WebSocket hace el upgrade a WebSocket y entrega la conexión al hub para
// que corran sus pumps de lectura/escritura y el heartbeat. La identidad
// del usuario ya viene validada por el gateway (ADR-0008) en el header
// X-User-Id; si falta, la request no pasó por el gateway y se rechaza.
//
// maxMessageLength es CA4 (config.MaxMessageLength); cada MessageSendFrame
// se valida contra CA2 (vacío) y CA4 antes de llegar a ningún handler
// (SCRUM-136).
//
// Todavía no suscribe la conexión a ningún canal: qué canales puede recibir
// un usuario depende de la proyección de autorización de SCRUM-137, que
// todavía no existe. Un mensaje que pasa la validación no persiste ni se
// publica al bus todavía — eso es SCRUM-135, que reemplaza el handler
// no-op de acá abajo por el suyo.
func WebSocket(hub *realtime.Hub, logger *slog.Logger, maxMessageLength int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		userID := r.Header.Get("X-User-Id")
		if userID == "" {
			http.Error(w, "missing X-User-Id", http.StatusUnauthorized)
			return
		}

		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			logger.Warn("websocket upgrade failed", "error", err)
			return
		}

		conn := realtime.NewConn(hub, ws,
			realtime.WithUserID(userID),
			realtime.WithMaxMessageLength(maxMessageLength),
			realtime.WithMessageSendHandler(loggingMessageSendHandler{logger: logger}),
		)
		go conn.Serve()
	}
}

// loggingMessageSendHandler es el handler de SCRUM-136 para un
// MessageSendFrame que ya pasó CA2/CA4: por ahora solo deja rastro de que
// llegó, en vez de un no-op silencioso. SCRUM-135 lo reemplaza por el que
// persiste, ackea y publica.
type loggingMessageSendHandler struct {
	logger *slog.Logger
}

func (h loggingMessageSendHandler) HandleMessageSend(_ context.Context, userID string, frame realtime.MessageSendFrame, correlationID string) {
	h.logger.Info("message.send validado, persistencia pendiente (SCRUM-135)",
		"userId", userID,
		"channelId", frame.ChannelID,
		"clientMessageId", frame.ClientMessageID,
		"correlationId", correlationID,
	)
}
