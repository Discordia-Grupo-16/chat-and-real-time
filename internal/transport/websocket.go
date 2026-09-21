package transport

import (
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
// se valida contra CA2 (vacío) y CA4 antes de llegar a handler (SCRUM-136).
// En producción handler es un *MessageSendHandler, que persiste, ackea y
// publica (SCRUM-135).
//
// Todavía no suscribe la conexión a ningún canal: qué canales puede recibir
// un usuario depende de la proyección de autorización de SCRUM-137, que
// todavía no existe.
func WebSocket(hub *realtime.Hub, handler realtime.MessageSendHandler, logger *slog.Logger, maxMessageLength int) http.HandlerFunc {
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
			realtime.WithMessageSendHandler(handler),
		)
		go conn.Serve()
	}
}
