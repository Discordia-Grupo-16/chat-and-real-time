package realtime

import (
	"context"
	"sync"
	"time"
)

// Hub es el registro en memoria de conexiones WebSocket abiertas. Todas las
// mutaciones del registro corren en una sola goroutine (Run), así que los
// mapas no necesitan lock propio — cada método exportado solo le manda un
// mensaje a esa goroutine por un channel.
//
// Una conexión se suscribe a **servidores**, no a canales: la regla del CP1
// es que ser miembro de un servidor habilita todos sus canales, así que un
// MessageCreatedFrame le llega a todas las conexiones de los miembros del
// servidor y el cliente filtra por channelId. Un canal creado después de
// conectarse queda cubierto sin hacer nada. Las suscripciones se arman al
// conectar (ConnectHandler) y se actualizan en vivo cuando cambia una
// membresía (SubscribeUser / UnsubscribeUser, que dispara el relevo
// chat.membership.changed del bus).
//
// Con permisos por canal (ADR-0012, SCRUM-66, todavía sin implementar) un
// miembro puede no ver todos los canales del servidor: ahí el broadcast tiene
// que filtrar por canal o la suscripción bajar a ese nivel.
//
// Cada conexión tiene dos suscripciones por servidor (ADR-0019). La de
// mensajes (Subscribe, Broadcast) es la de los miembros con VIEW_CHANNEL: por
// ahí van los frames con datos, como los mensajes y los participantes de voz.
// La de avisos (SubscribeNotices, BroadcastNotice) es la de todos los miembros
// activos: por ahí van los avisos de UI de un servidor, que no llevan datos.
// Quien pierde VIEW_CHANNEL deja de recibir mensajes y sigue recibiendo avisos.
//
// Además del servidor, un frame puede ir a un usuario (SendToUser): llega a
// todas sus conexiones sin pasar por las suscripciones. Lo necesitan los
// avisos que no pueden depender de ellas, como el de quien acaba de perder el
// acceso a un servidor y ya fue desuscripto (ADR-0017).
//
// Además de broadcast y suscripciones, el hub cierra las conexiones de un
// usuario a pedido del bus (CloseUser), con el código de cierre que le pasen.
//
// Para la presencia (SCRUM-27) avisa cuándo cambian las conexiones de un
// usuario (OnConnectionsChanged) y cuenta cuántas tiene cada uno
// (ConnectionCounts, UserConnections). También guarda qué conexiones avisaron
// inactividad (SetIdle, IdleUsers).
type Hub struct {
	registerCh   chan *Conn
	unregisterCh chan *Conn
	subscribeCh  chan subscription
	userSubCh    chan userSubscription
	hasUserCh    chan hasUserQuery
	countsCh     chan countsQuery
	idleCh       chan idleRequest
	idleUsersCh  chan chan map[string]bool
	closeUserCh  chan closeUserRequest
	broadcastCh  chan broadcastMsg
	userCastCh   chan userCastMsg
	unicastCh    chan unicastMsg
	shutdownCh   chan chan struct{}

	wg sync.WaitGroup

	// onChange se fija antes de Run y no cambia: se lee sin lock.
	onChange func(userID string)

	conns         map[*Conn]struct{}
	servers       map[string]map[*Conn]struct{}
	noticeServers map[string]map[*Conn]struct{}
	users         map[string]map[*Conn]struct{}
}

type subscription struct {
	serverID string
	conn     *Conn
	notices  bool
}

type userSubscription struct {
	userID    string
	serverID  string
	subscribe bool
	notices   bool
}

type hasUserQuery struct {
	userID string
	resp   chan bool
}

type countsQuery struct {
	userID string // vacío: todos los usuarios conectados
	resp   chan map[string]int
}

type idleRequest struct {
	conn *Conn
	idle bool
	resp chan bool // si el valor cambió
}

type closeUserRequest struct {
	userID       string
	openedBefore time.Time
	code         int
	reason       string
	resp         chan int
}

type broadcastMsg struct {
	serverID string
	payload  []byte
	notices  bool
	all      bool
}

type userCastMsg struct {
	userID  string
	payload []byte
}

type unicastMsg struct {
	conn    *Conn
	payload []byte
}

// NewHub arma un Hub vacío. Hay que llamar a Run en su propia goroutine
// antes de servir cualquier conexión.
func NewHub() *Hub {
	return &Hub{
		registerCh:    make(chan *Conn),
		unregisterCh:  make(chan *Conn),
		subscribeCh:   make(chan subscription),
		userSubCh:     make(chan userSubscription),
		hasUserCh:     make(chan hasUserQuery),
		countsCh:      make(chan countsQuery),
		idleCh:        make(chan idleRequest),
		idleUsersCh:   make(chan chan map[string]bool),
		closeUserCh:   make(chan closeUserRequest),
		broadcastCh:   make(chan broadcastMsg),
		userCastCh:    make(chan userCastMsg),
		unicastCh:     make(chan unicastMsg),
		shutdownCh:    make(chan chan struct{}),
		conns:         make(map[*Conn]struct{}),
		servers:       make(map[string]map[*Conn]struct{}),
		noticeServers: make(map[string]map[*Conn]struct{}),
		users:         make(map[string]map[*Conn]struct{}),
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
			if c.userID != "" {
				addTo(h.users, c.userID, c)
			}
		case c := <-h.unregisterCh:
			h.closeConn(c)
		case sub := <-h.subscribeCh:
			if sub.conn.closed {
				// El hub ya la cerró (cliente lento o shutdown) y su send
				// está cerrado: suscribirla haría que el próximo broadcast
				// escriba en un channel cerrado y tire el proceso.
				continue
			}
			h.subscribe(sub.serverID, sub.conn, sub.notices)
		case sub := <-h.userSubCh:
			for c := range h.users[sub.userID] {
				if sub.subscribe {
					h.subscribe(sub.serverID, c, sub.notices)
				} else {
					h.unsubscribe(sub.serverID, c, sub.notices)
				}
			}
		case q := <-h.hasUserCh:
			q.resp <- len(h.users[q.userID]) > 0
		case q := <-h.countsCh:
			q.resp <- h.countConnections(q.userID)
		case req := <-h.idleCh:
			_, open := h.conns[req.conn]
			changed := open && req.conn.idle != req.idle
			if changed {
				req.conn.idle = req.idle
			}
			req.resp <- changed
		case resp := <-h.idleUsersCh:
			resp <- h.idleUsers()
		case req := <-h.closeUserCh:
			closed := 0
			for c := range h.users[req.userID] {
				if c.openedAt.After(req.openedBefore) {
					continue // abierta después del evento: sesión nueva, se queda (E13)
				}
				// Antes de closeConn: close(send) es lo que hace visibles
				// estos campos a writePump.
				c.closeCode, c.closeReason = req.code, req.reason
				h.closeConn(c) // se saca de h.users[req.userID]: válido mientras se itera
				closed++
			}
			req.resp <- closed
		case msg := <-h.broadcastCh:
			if msg.all {
				for c := range h.conns {
					select {
					case c.send <- msg.payload:
					default:
						h.closeConn(c)
					}
				}
				continue
			}
			index := h.servers
			if msg.notices {
				index = h.noticeServers
			}
			for c := range index[msg.serverID] {
				select {
				case c.send <- msg.payload:
				default:
					// Cliente lento: en vez de bloquear el broadcast para
					// todos los demás suscriptos, se lo descarta.
					h.closeConn(c)
				}
			}
		case msg := <-h.userCastCh:
			for c := range h.users[msg.userID] {
				select {
				case c.send <- msg.payload:
				default:
					// Mismo criterio que Broadcast. closeConn saca a c de
					// h.users[msg.userID] mientras se itera: válido en Go.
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

func (h *Hub) countConnections(userID string) map[string]int {
	if userID != "" {
		return map[string]int{userID: len(h.users[userID])}
	}
	counts := make(map[string]int, len(h.users))
	for id, conns := range h.users {
		counts[id] = len(conns)
	}
	return counts
}

func (h *Hub) idleUsers() map[string]bool {
	idle := make(map[string]bool)
	for userID, conns := range h.users {
		all := true
		for c := range conns {
			all = all && c.idle
		}
		if all {
			idle[userID] = true
		}
	}
	return idle
}

func (h *Hub) subscribe(serverID string, c *Conn, notices bool) {
	if notices {
		addTo(h.noticeServers, serverID, c)
		c.noticeServers[serverID] = struct{}{}
		return
	}
	addTo(h.servers, serverID, c)
	c.servers[serverID] = struct{}{}
}

func (h *Hub) unsubscribe(serverID string, c *Conn, notices bool) {
	if notices {
		removeFrom(h.noticeServers, serverID, c)
		delete(c.noticeServers, serverID)
		return
	}
	removeFrom(h.servers, serverID, c)
	delete(c.servers, serverID)
}

// closeConn saca a c del registro, de cada servidor al que estaba
// suscripta y del índice por usuario, y cierra su send channel para que
// writePump mande un cierre ordenado. Es seguro llamarla más de una vez
// para la misma conexión (un unregister que compite con un cierre iniciado
// por el hub terminan acá los dos).
func (h *Hub) closeConn(c *Conn) {
	if _, ok := h.conns[c]; !ok {
		return
	}
	delete(h.conns, c)
	for id := range c.servers {
		removeFrom(h.servers, id, c)
	}
	for id := range c.noticeServers {
		removeFrom(h.noticeServers, id, c)
	}
	if c.userID != "" {
		removeFrom(h.users, c.userID, c)
	}
	c.closed = true
	close(c.send)
}

func addTo(index map[string]map[*Conn]struct{}, key string, c *Conn) {
	set, ok := index[key]
	if !ok {
		set = make(map[*Conn]struct{})
		index[key] = set
	}
	set[c] = struct{}{}
}

func removeFrom(index map[string]map[*Conn]struct{}, key string, c *Conn) {
	set := index[key]
	delete(set, c)
	if len(set) == 0 {
		delete(index, key)
	}
}

// Register agrega una conexión recién aceptada al hub y la trackea en el
// WaitGroup de shutdown. Conn.Serve la llama; los tests pueden llamarla
// directo contra una conexión de prueba.
func (h *Hub) Register(c *Conn) {
	h.wg.Add(1)
	h.registerCh <- c
	h.notifyChange(c.userID)
}

// Unregister saca a c del hub. La llama el read pump de la conexión una
// vez que el socket terminó, gane o pierda la carrera contra un shutdown
// del hub.
func (h *Hub) Unregister(c *Conn) {
	defer h.wg.Done()
	h.unregisterCh <- c
	h.notifyChange(c.userID)
}

// OnConnectionsChanged fija la función a la que se avisa cada vez que se
// registra o se desregistra una conexión de un usuario, o una cambia su
// inactividad (SetIdle). Hay que llamarla antes
// de Run. fn corre en la goroutine de la conexión, no en la del hub, así que
// puede consultarle al hub, pero no tiene que bloquear.
//
// Las conexiones que cierra el hub por su cuenta (cliente lento, CloseUser,
// Shutdown) también avisan: su read pump termina y llama a Unregister.
func (h *Hub) OnConnectionsChanged(fn func(userID string)) {
	h.onChange = fn
}

func (h *Hub) notifyChange(userID string) {
	if h.onChange != nil && userID != "" {
		h.onChange(userID)
	}
}

// ConnectionCounts devuelve cuántas conexiones abiertas tiene en esta
// instancia cada usuario conectado.
func (h *Hub) ConnectionCounts() map[string]int {
	return h.queryCounts("")
}

// UserConnections devuelve cuántas conexiones abiertas tiene userID en esta
// instancia.
func (h *Hub) UserConnections(userID string) int {
	if userID == "" {
		return 0
	}
	return h.queryCounts(userID)[userID]
}

func (h *Hub) queryCounts(userID string) map[string]int {
	resp := make(chan map[string]int, 1)
	h.countsCh <- countsQuery{userID: userID, resp: resp}
	return <-resp
}

// SetIdle anota si el cliente de c está inactivo (frame presence.activity) y,
// si el valor cambió, avisa igual que cuando cambian las conexiones. Una
// conexión nueva arranca activa. Si el hub ya cerró c, no hace nada.
func (h *Hub) SetIdle(c *Conn, idle bool) {
	resp := make(chan bool, 1)
	h.idleCh <- idleRequest{conn: c, idle: idle, resp: resp}
	if <-resp {
		h.notifyChange(c.userID)
	}
}

// IdleUsers devuelve los usuarios que tienen todas sus conexiones en esta
// instancia inactivas.
func (h *Hub) IdleUsers() map[string]bool {
	resp := make(chan map[string]bool, 1)
	h.idleUsersCh <- resp
	return <-resp
}

// Subscribe agrega a c al conjunto de conexiones que reciben los Broadcast
// de serverID. Si el hub ya cerró c, no hace nada.
func (h *Hub) Subscribe(serverID string, c *Conn) {
	h.subscribeCh <- subscription{serverID: serverID, conn: c}
}

// SubscribeUser suscribe a serverID todas las conexiones abiertas de
// userID en esta instancia (un usuario puede tener varias pestañas). Si no
// tiene ninguna, no hace nada.
func (h *Hub) SubscribeUser(userID, serverID string) {
	h.userSubCh <- userSubscription{userID: userID, serverID: serverID, subscribe: true}
}

// UnsubscribeUser saca a todas las conexiones de userID de serverID.
func (h *Hub) UnsubscribeUser(userID, serverID string) {
	h.userSubCh <- userSubscription{userID: userID, serverID: serverID, subscribe: false}
}

// HasUser indica si userID tiene al menos una conexión abierta en esta
// instancia. Es lo que usa el relevo de membresías para no consultar la
// proyección por usuarios que están conectados a otra instancia.
func (h *Hub) HasUser(userID string) bool {
	resp := make(chan bool, 1)
	h.hasUserCh <- hasUserQuery{userID: userID, resp: resp}
	return <-resp
}

// CloseUser cierra las conexiones de userID en esta instancia que se abrieron
// en openedBefore o antes, mandándoles un cierre WebSocket con code y reason.
// Las abiertas después son una sesión más nueva que el evento que lo pidió y
// se dejan (E13). Devuelve cuántas cerró; 0 es el caso normal en las
// instancias que no tienen a ese usuario, no un error.
func (h *Hub) CloseUser(userID string, openedBefore time.Time, code int, reason string) int {
	resp := make(chan int, 1)
	h.closeUserCh <- closeUserRequest{
		userID:       userID,
		openedBefore: openedBefore,
		code:         code,
		reason:       reason,
		resp:         resp,
	}
	return <-resp
}

// Broadcast encola payload para entregarlo a cada conexión suscripta a
// serverID en este momento. Una conexión cuyo buffer de salida ya está
// lleno se descarta en vez de dejar que trabe el broadcast.
func (h *Hub) Broadcast(serverID string, payload []byte) {
	h.broadcastCh <- broadcastMsg{serverID: serverID, payload: payload}
}

// SendToUser encola payload para todas las conexiones abiertas de userID en
// esta instancia (un usuario puede tener varias pestañas), estén o no
// suscriptas a algún servidor. Que el usuario no tenga ninguna es el caso
// normal en las N-1 instancias que no lo tienen conectado, no un error. Un
// buffer de salida lleno descarta la conexión, igual que en Broadcast.
func (h *Hub) SendToUser(userID string, payload []byte) {
	h.userCastCh <- userCastMsg{userID: userID, payload: payload}
}

// SendToConn encola payload para c en particular, no para todos los
// suscriptos a un servidor. Es lo que usa Conn para contestarle un
// ErrorFrame o un ack al socket que mandó un MessageSendFrame: pasa por Run
// igual que Broadcast, así ninguna goroutine de lectura escribe c.send por
// su cuenta y compite con el cierre que hace closeConn.
func (h *Hub) SendToConn(c *Conn, payload []byte) {
	h.unicastCh <- unicastMsg{conn: c, payload: payload}
}

// SubscribeNotices agrega a c al conjunto que recibe los BroadcastNotice de
// serverID. Si el hub ya cerró c, no hace nada.
func (h *Hub) SubscribeNotices(serverID string, c *Conn) {
	h.subscribeCh <- subscription{serverID: serverID, conn: c, notices: true}
}

// SubscribeUserNotices suscribe a los avisos de serverID todas las
// conexiones de userID en esta instancia. Sin conexiones, no hace nada.
func (h *Hub) SubscribeUserNotices(userID, serverID string) {
	h.userSubCh <- userSubscription{userID: userID, serverID: serverID, subscribe: true, notices: true}
}

// UnsubscribeUserNotices saca a todas las conexiones de userID de los avisos
// de serverID.
func (h *Hub) UnsubscribeUserNotices(userID, serverID string) {
	h.userSubCh <- userSubscription{userID: userID, serverID: serverID, subscribe: false, notices: true}
}

// BroadcastNotice entrega payload a las conexiones suscriptas a los avisos de
// serverID: todos los miembros activos, tengan o no VIEW_CHANNEL.
func (h *Hub) BroadcastNotice(serverID string, payload []byte) {
	h.broadcastCh <- broadcastMsg{serverID: serverID, payload: payload, notices: true}
}

// BroadcastAll encola payload para todas las conexiones abiertas en esta
// instancia, sin depender de suscripciones a servidores.
func (h *Hub) BroadcastAll(payload []byte) {
	h.broadcastCh <- broadcastMsg{payload: payload, all: true}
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
