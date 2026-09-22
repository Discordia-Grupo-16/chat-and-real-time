package realtime

import (
	"context"
	"sync"
)

// Hub es el registro en memoria de conexiones WebSocket abiertas, indexado
// por el canal al que están suscriptas. Todas las mutaciones del registro
// corren en una sola goroutine (Run), así que los mapas no necesitan lock
// propio — cada método exportado solo le manda un mensaje a esa goroutine
// por un channel.
//
// Suscribir una conexión a un canal es un paso aparte de registrarla
// (Register solo la trackea para heartbeat y shutdown). Hoy nada llama a
// Subscribe: la proyección de autorización ya existe (SCRUM-137), pero el
// protocolo todavía no define cómo pide un cliente suscribirse a un canal.
// El registro ya queda listo para cuando lo defina.
type Hub struct {
	registerCh   chan *Conn
	unregisterCh chan *Conn
	subscribeCh  chan subscription
	broadcastCh  chan broadcastMsg
	unicastCh    chan unicastMsg
	shutdownCh   chan chan struct{}

	wg sync.WaitGroup

	conns    map[*Conn]struct{}
	channels map[string]map[*Conn]struct{}
}

type subscription struct {
	channelID string
	conn      *Conn
}

type broadcastMsg struct {
	channelID string
	payload   []byte
}

type unicastMsg struct {
	conn    *Conn
	payload []byte
}

// NewHub arma un Hub vacío. Hay que llamar a Run en su propia goroutine
// antes de servir cualquier conexión.
func NewHub() *Hub {
	return &Hub{
		registerCh:   make(chan *Conn),
		unregisterCh: make(chan *Conn),
		subscribeCh:  make(chan subscription),
		broadcastCh:  make(chan broadcastMsg),
		unicastCh:    make(chan unicastMsg),
		shutdownCh:   make(chan chan struct{}),
		conns:        make(map[*Conn]struct{}),
		channels:     make(map[string]map[*Conn]struct{}),
	}
}

// Run procesa mutaciones del registro hasta que ctx se cancela. Tiene que
// seguir corriendo durante toda la vida del hub, incluso mientras Shutdown
// está drenando conexiones: el read pump de una conexión se reporta por
// unregisterCh como su último paso, y ese send se queda bloqueado hasta
// que Run lo recibe.
func (h *Hub) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case c := <-h.registerCh:
			h.conns[c] = struct{}{}
		case c := <-h.unregisterCh:
			h.closeConn(c)
		case sub := <-h.subscribeCh:
			set, ok := h.channels[sub.channelID]
			if !ok {
				set = make(map[*Conn]struct{})
				h.channels[sub.channelID] = set
			}
			set[sub.conn] = struct{}{}
			sub.conn.channels[sub.channelID] = struct{}{}
		case msg := <-h.broadcastCh:
			for c := range h.channels[msg.channelID] {
				select {
				case c.send <- msg.payload:
				default:
					// Cliente lento: en vez de bloquear el broadcast para
					// todos los demás suscriptos, se lo descarta.
					h.closeConn(c)
				}
			}
		case msg := <-h.unicastCh:
			if _, ok := h.conns[msg.conn]; !ok {
				// Ya se desregistró (cerró el socket, o perdió la carrera
				// contra un Shutdown) — no hay send channel al que
				// escribirle, y ya de por sí nadie del otro lado va a leer
				// esto.
				continue
			}
			select {
			case msg.conn.send <- msg.payload:
			default:
				// Mismo criterio que Broadcast: un buffer lleno es un
				// cliente lento, se descarta en vez de bloquear al hub.
				h.closeConn(msg.conn)
			}
		case ack := <-h.shutdownCh:
			for c := range h.conns {
				h.closeConn(c)
			}
			close(ack)
		}
	}
}

// closeConn saca a c del registro y de cada canal al que estaba
// suscripta, y cierra su send channel para que writePump mande un cierre
// ordenado. Es seguro llamarla más de una vez para la misma conexión (un
// unregister que compite con un cierre iniciado por el hub terminan acá
// los dos).
func (h *Hub) closeConn(c *Conn) {
	if _, ok := h.conns[c]; !ok {
		return
	}
	delete(h.conns, c)
	for id := range c.channels {
		set := h.channels[id]
		delete(set, c)
		if len(set) == 0 {
			delete(h.channels, id)
		}
	}
	close(c.send)
}

// Register agrega una conexión recién aceptada al hub y la trackea en el
// WaitGroup de shutdown. Conn.Serve la llama; los tests pueden llamarla
// directo contra una conexión de prueba.
func (h *Hub) Register(c *Conn) {
	h.wg.Add(1)
	h.registerCh <- c
}

// Unregister saca a c del hub. La llama el read pump de la conexión una
// vez que el socket terminó, gane o pierda la carrera contra un shutdown
// del hub.
func (h *Hub) Unregister(c *Conn) {
	defer h.wg.Done()
	h.unregisterCh <- c
}

// Subscribe agrega a c al conjunto de conexiones que reciben los
// Broadcast de channelID.
func (h *Hub) Subscribe(channelID string, c *Conn) {
	h.subscribeCh <- subscription{channelID: channelID, conn: c}
}

// Broadcast encola payload para entregarlo a cada conexión suscripta a
// channelID en este momento. Una conexión cuyo buffer de salida ya está
// lleno se descarta en vez de dejar que trabe el broadcast.
func (h *Hub) Broadcast(channelID string, payload []byte) {
	h.broadcastCh <- broadcastMsg{channelID: channelID, payload: payload}
}

// SendToConn encola payload para c en particular, no para todos los
// suscriptos a un canal. Es lo que usa Conn para contestarle un ErrorFrame
// al socket que mandó un MessageSendFrame inválido: pasa por Run igual que
// Broadcast, así ninguna goroutine de lectura escribe c.send por su cuenta
// y compite con el cierre que hace closeConn.
func (h *Hub) SendToConn(c *Conn, payload []byte) {
	h.unicastCh <- unicastMsg{conn: c, payload: payload}
}

// Shutdown cierra cada conexión abierta con un cierre WebSocket ordenado
// (1001, going away) y espera a que sus pumps de lectura/escritura
// terminen, o a que ctx expire, lo que pase primero.
func (h *Hub) Shutdown(ctx context.Context) {
	ack := make(chan struct{})
	select {
	case h.shutdownCh <- ack:
		<-ack
	case <-ctx.Done():
		return
	}

	done := make(chan struct{})
	go func() {
		h.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
	}
}
