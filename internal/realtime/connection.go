package realtime

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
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

// defaultMaxMessageLength es CA4 cuando nadie pasa WithMaxMessageLength —
// en producción siempre lo pasa transport.WebSocket con el valor de
// config.MaxMessageLength; este default es el que usan los tests que no
// necesitan un límite particular.
const defaultMaxMessageLength = 2000

// Conn envuelve un WebSocket ya aceptado. Una goroutine lee del socket
// (readPump) y otra drena el buffer de salida y escribe (writePump); el
// heartbeat ping/pong corre en la goroutine de escritura.
type Conn struct {
	hub *Hub
	ws  *websocket.Conn

	send chan []byte

	// servers, noticeServers y closed los muta únicamente la goroutine de
	// Hub.Run (suscripciones y el cierre en closeConn) — esta conexión nunca
	// los toca directamente. servers son los servidores cuyos mensajes recibe y
	// noticeServers, los servidores cuyos avisos de UI recibe (ADR-0019).
	servers       map[string]struct{}
	noticeServers map[string]struct{}
	closed        bool

	// idle lo muta y lo lee solo Hub.Run (SetIdle, IdleUsers).
	idle bool

	// closeCode y closeReason también los muta solo Hub.Run (CloseUser).
	// 0 significa 1001 going away. Se setean antes de close(send), que
	// happens-before que writePump observe el channel cerrado, así que
	// writePump los lee sin lock.
	closeCode   int
	closeReason string

	// openedAt es el reloj de esta instancia; se compara contra el occurredAt
	// del evento (E13).
	openedAt time.Time

	// userID es la identidad ya validada por el gateway (X-User-Id). Se le
	// pasa tal cual al handler de un MessageSendFrame válido.
	userID string

	// maxMessageLength es CA4, en runes.
	maxMessageLength int

	// cloudinaryURLPrefix es el prefijo esperado para las URLs de adjuntos
	// (https://res.cloudinary.com/<cloudName>/). Vacío en desarrollo local:
	// la validación de URL se omite.
	cloudinaryURLPrefix string

	// handler procesa un MessageSendFrame ya validado (CA2/CA4). Ver
	// MessageSendHandler.
	handler MessageSendHandler

	// onConnect arma las suscripciones iniciales. Ver ConnectHandler.
	onConnect ConnectHandler
}

// ConnOption ajusta una Conn al construirla.
type ConnOption func(*Conn)

// WithUserID fija la identidad del emisor, ya validada por el gateway.
func WithUserID(userID string) ConnOption {
	return func(c *Conn) { c.userID = userID }
}

// WithMaxMessageLength fija CA4 para esta conexión. En producción viene de
// config.MaxMessageLength.
func WithMaxMessageLength(n int) ConnOption {
	return func(c *Conn) { c.maxMessageLength = n }
}

// WithCloudinaryURLPrefix fija el prefijo de URL de Cloudinary para validar
// adjuntos. En producción viene de config.CloudinaryCloudName. Si está vacío
// (desarrollo local) la validación de URL se omite.
func WithCloudinaryURLPrefix(prefix string) ConnOption {
	return func(c *Conn) { c.cloudinaryURLPrefix = prefix }
}

// WithMessageSendHandler reemplaza el handler de un MessageSendFrame ya
// validado. Sin esta opción, NewConn usa un no-op (ver MessageSendHandler).
func WithMessageSendHandler(h MessageSendHandler) ConnOption {
	return func(c *Conn) {
		if h != nil {
			c.handler = h
		}
	}
}

// WithConnectHandler fija el ConnectHandler que arma las suscripciones
// iniciales de la conexión. Sin esta opción la conexión arranca sin
// suscripciones.
func WithConnectHandler(h ConnectHandler) ConnOption {
	return func(c *Conn) { c.onConnect = h }
}

// NewConn crea una conexión lista para Serve. ws ya tiene que venir de un
// upgrade exitoso.
func NewConn(hub *Hub, ws *websocket.Conn, opts ...ConnOption) *Conn {
	c := &Conn{
		hub:              hub,
		ws:               ws,
		send:             make(chan []byte, sendBuffer),
		servers:          make(map[string]struct{}),
		noticeServers:    make(map[string]struct{}),
		maxMessageLength: defaultMaxMessageLength,
		handler:          noopMessageSendHandler{},
		openedAt:         time.Now(),
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// Serve registra la conexión en el hub, arma sus suscripciones iniciales y
// corre sus dos pumps hasta que el socket se cierra, de cualquier lado.
// Bloquea al caller — se llama en su propia goroutine desde el handler HTTP
// del upgrade.
//
// El ConnectHandler corre después de Register a propósito. Un relevo de
// membresía que llegue antes de la foto ya encuentra al usuario registrado
// (SubscribeUser lo alcanza), y uno que llegue después ya está reflejado en
// la proyección que lee la foto. Así no queda ventana en la que el usuario
// se pierda un cambio.
//
// Si la foto falla, la conexión se cierra con 1011 para que el cliente
// reconecte, en vez de quedar abierta sin recibir nada.
func (c *Conn) Serve() {
	c.hub.Register(c)
	go c.writePump()

	if c.onConnect != nil {
		if err := c.onConnect.HandleConnect(context.Background(), connSubscriber{c: c}, c.userID); err != nil {
			_ = c.ws.WriteControl(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseInternalServerErr, "subscriptions unavailable"),
				time.Now().Add(writeWait))
			c.hub.Unregister(c)
			_ = c.ws.Close()
			return
		}
	}

	c.readPump()
}

// connSubscriber es el Subscriber que recibe el ConnectHandler: suscribe a
// esta conexión, vía el hub.
type connSubscriber struct {
	c *Conn
}

func (s connSubscriber) Subscribe(serverID string) {
	s.c.hub.Subscribe(serverID, s.c)
}

func (s connSubscriber) SubscribeNotices(serverID string) {
	s.c.hub.SubscribeNotices(serverID, s.c)
}

// readPump lee frames del socket hasta que falla o el otro lado cierra, y
// despacha cada uno con handleFrame. También sostiene el heartbeat: cada
// pong recibido empuja el read deadline, y si no llega ninguno antes de
// pongWait la lectura falla y la conexión se da por muerta.
//
// Los frames de un mismo cliente llegan por esta única goroutine y se
// procesan uno a la vez: el orden por emisor sale gratis sin tener que
// particionar nada (PLAN-SPRINT-1 §3.1).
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
		_, payload, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		c.handleFrame(payload)
	}
}

// handleFrame decodifica un frame entrante y lo despacha. Los frames que
// manda un cliente son MessageSendFrame y PresenceActivityFrame
// (protocolo-tiempo-real.md); cualquier otra cosa —JSON inválido, `type`
// desconocido o ausente— se ignora en silencio. No hay código de ErrorFrame
// para "frame que no entiendo", y el único caller de este socket es el gateway
// copiando frames sin interpretarlos, así que no debería llegar nada así salvo
// un cliente roto.
func (c *Conn) handleFrame(payload []byte) {
	var discriminator struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(payload, &discriminator); err != nil {
		return
	}
	switch discriminator.Type {
	case FrameTypeMessageSend:
		c.handleMessageSend(payload)
	case FrameTypePresenceActivity:
		// Sin respuesta: si el estado derivado cambia, llega un `presence`.
		if idle, ok := parsePresenceActivity(payload); ok {
			c.hub.SetIdle(c, idle)
		}
	}
}

func (c *Conn) handleMessageSend(payload []byte) {
	var frame MessageSendFrame
	if err := json.Unmarshal(payload, &frame); err != nil {
		return
	}

	// correlationId identifica esta acción de punta a punta (SCRUM-141).
	// El gateway no puede inyectarlo por frame porque no interpreta el
	// contenido, así que nace acá.
	correlationID := uuid.NewString()

	if code, details, ok := validateContent(frame.Content, c.maxMessageLength, len(frame.Attachments) > 0); !ok {
		c.sendError(code, correlationID, details)
		return
	}

	if code, ok := validateAttachments(frame.Attachments, c.cloudinaryURLPrefix); !ok {
		c.sendError(code, correlationID, nil)
		return
	}

	c.handler.HandleMessageSend(context.Background(), connReplier{c: c}, c.userID, frame, correlationID)
}

// connReplier es el Replier que recibe el handler de un MessageSendFrame:
// contesta solo a c, vía el hub.
type connReplier struct {
	c *Conn
}

func (r connReplier) Ack(ack MessageAckFrame) {
	ack.Type = FrameTypeMessageAck
	payload, err := json.Marshal(ack)
	if err != nil {
		// Mismo criterio que sendError: MessageAckFrame solo tiene tipos
		// que siempre serializan.
		return
	}
	r.c.hub.SendToConn(r.c, payload)
}

func (r connReplier) Error(code, correlationID string) {
	r.c.sendError(code, correlationID, nil)
}

// sendError arma un ErrorFrame y lo encola solo para este socket, vía el
// hub (ver Hub.SendToConn) para no escribir c.send desde afuera de Run.
func (c *Conn) sendError(code, correlationID string, details *ErrorDetails) {
	payload, err := json.Marshal(ErrorFrame{
		Type: FrameTypeError,
		Error: ErrorDetail{
			Code:          code,
			Message:       errorMessage(code, details),
			CorrelationID: correlationID,
			Details:       details,
		},
	})
	if err != nil {
		// No debería pasar: ErrorFrame solo tiene tipos que siempre
		// serializan. Si pasa, no hay nada mejor que loguearlo y seguir —
		// no vale la pena tumbar la conexión por esto.
		return
	}
	c.hub.SendToConn(c, payload)
}

// writePump drena c.send y escribe cada frame al socket, y manda un ping
// cada pingPeriod. Cuando el hub cierra c.send (unregister o shutdown),
// manda el cierre WebSocket ordenado y termina: 1001 (going away) salvo que
// el hub haya fijado closeCode (CloseUser).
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
				code, reason := websocket.CloseGoingAway, ""
				if c.closeCode != 0 {
					code, reason = c.closeCode, c.closeReason
				}
				_ = c.ws.WriteMessage(
					websocket.CloseMessage,
					websocket.FormatCloseMessage(code, reason),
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
