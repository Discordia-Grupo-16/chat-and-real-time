package realtime

import (
	"time"

	"github.com/gorilla/websocket"
)

// Deliberadamente vars y no consts: los tests de heartbeat y de descarte
// de cliente lento los pisan a valores chicos para no correr minutos
// reales (ver heartbeat_internal_test.go). Los valores de acá abajo son
// los que rigen siempre en producción.
var (
	// writeWait acota cuánto puede tardar una sola escritura (frame de
	// datos o de control) antes de darla por perdida.
	writeWait = 10 * time.Second

	// pongWait es el deadline para recibir un pong desde el último (o
	// desde que se abrió el socket). Si vence, se da la conexión por
	// muerta y se cierra del lado servidor.
	pongWait = 60 * time.Second

	// pingPeriod tiene que ser menor que pongWait para que salga al menos
	// un ping antes de que venza el deadline del lado servidor.
	pingPeriod = (pongWait * 9) / 10

	// maxMessageSize acota cuánto lee el socket por frame. Es un límite de
	// transporte, no el de contenido de CA4 (2000 caracteres), que se
	// valida sobre el frame ya parseado en SCRUM-136.
	maxMessageSize int64 = 8192

	// sendBuffer acota cuántos frames salientes pueden hacer cola antes de
	// que la conexión se considere un cliente lento y se la descarte.
	sendBuffer = 16
)

// Conn envuelve un WebSocket ya aceptado. Una goroutine lee del socket
// (readPump) y otra drena el buffer de salida y escribe (writePump); el
// heartbeat ping/pong corre en la goroutine de escritura.
type Conn struct {
	hub *Hub
	ws  *websocket.Conn

	send chan []byte

	// channels lo muta únicamente la goroutine de Hub.Run (Subscribe y el
	// cierre en closeConn) — esta conexión nunca lo toca directamente.
	channels map[string]struct{}
}

// NewConn crea una conexión lista para Serve. ws ya tiene que venir de un
// upgrade exitoso.
func NewConn(hub *Hub, ws *websocket.Conn) *Conn {
	return &Conn{
		hub:      hub,
		ws:       ws,
		send:     make(chan []byte, sendBuffer),
		channels: make(map[string]struct{}),
	}
}

// Serve registra la conexión en el hub y corre sus dos pumps hasta que el
// socket se cierra, de cualquier lado. Bloquea al caller — se llama en su
// propia goroutine desde el handler HTTP del upgrade.
func (c *Conn) Serve() {
	c.hub.Register(c)
	go c.writePump()
	c.readPump()
}

// readPump lee frames del socket hasta que falla o el otro lado cierra.
// Hoy no interpreta el contenido de los frames — eso arranca en
// SCRUM-134/136 — pero sí sostiene el heartbeat: cada pong recibido
// empuja el read deadline, y si no llega ninguno antes de pongWait la
// lectura falla y la conexión se da por muerta.
func (c *Conn) readPump() {
	defer func() {
		c.hub.Unregister(c)
		_ = c.ws.Close()
	}()

	c.ws.SetReadLimit(maxMessageSize)
	_ = c.ws.SetReadDeadline(time.Now().Add(pongWait))
	c.ws.SetPongHandler(func(string) error {
		return c.ws.SetReadDeadline(time.Now().Add(pongWait))
	})

	for {
		if _, _, err := c.ws.ReadMessage(); err != nil {
			return
		}
	}
}

// writePump drena c.send y escribe cada frame al socket, y manda un ping
// cada pingPeriod. Cuando el hub cierra c.send (unregister o shutdown),
// manda el cierre WebSocket ordenado (1001, going away) y termina.
func (c *Conn) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		_ = c.ws.Close()
	}()

	for {
		select {
		case payload, ok := <-c.send:
			_ = c.ws.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				_ = c.ws.WriteMessage(
					websocket.CloseMessage,
					websocket.FormatCloseMessage(websocket.CloseGoingAway, ""),
				)
				return
			}
			if err := c.ws.WriteMessage(websocket.TextMessage, payload); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.ws.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.ws.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}
