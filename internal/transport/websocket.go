package transport

import (
	"log/slog"
	"net/http"

	"github.com/google/uuid"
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
// onConnect arma las suscripciones iniciales de la conexión (en
// producción, *SubscriptionsOnConnect: todos los servidores del usuario).
//
// El gateway también manda X-Correlation-Id, el id de la request del
// handshake (SCRUM-141). Se loguea al abrir la conexión para poder cruzar
// el log del gateway con el de esta instancia. Si falta (conexión directa
// en desarrollo) se genera uno, porque es observabilidad y no una frontera
// de seguridad como X-User-Id. No es el correlationId de cada mensaje: ese
// lo genera Conn por cada MessageSendFrame.
//
// maxMessageLength es CA4 (config.MaxMessageLength); cada MessageSendFrame
// se valida contra CA2 (vacío) y CA4 antes de llegar a handler (SCRUM-136).
// En producción handler es un *MessageSendHandler, que autoriza contra la
// proyección (SCRUM-137), persiste, ackea y publica (SCRUM-135).
func WebSocket(hub *realtime.Hub, onConnect realtime.ConnectHandler, handler realtime.MessageSendHandler, logger *slog.Logger, maxMessageLength int, cloudinaryURLPrefix string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		raw := r.Header.Get("X-User-Id")
		if raw == "" {
			http.Error(w, "missing X-User-Id", http.StatusUnauthorized)
			return
		}
		// Forma canónica del UUID: con ella se indexa la conexión en el hub
		// y se buscan las membresías, y es la misma que usa la proyección.
		// Dos grafías del mismo usuario no pueden terminar en dos claves.
		id, err := uuid.Parse(raw)
		if err != nil {
			http.Error(w, "invalid X-User-Id", http.StatusUnauthorized)
			return
		}
		userID := id.String()

		correlationID := r.Header.Get("X-Correlation-Id")
		if correlationID == "" {
			correlationID = uuid.NewString()
		}

		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			logger.Warn("websocket upgrade failed", "correlationId", correlationID, "error", err)
			return
		}
		logger.Info("websocket connection opened", "correlationId", correlationID, "userId", userID)

		conn := realtime.NewConn(hub, ws,
			realtime.WithUserID(userID),
			realtime.WithMaxMessageLength(maxMessageLength),
			realtime.WithCloudinaryURLPrefix(cloudinaryURLPrefix),
			realtime.WithMessageSendHandler(handler),
			realtime.WithConnectHandler(onConnect),
		)
		go conn.Serve()
	}
}
