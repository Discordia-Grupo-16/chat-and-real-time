package transport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"time"

	"github.com/google/uuid"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/access"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/problem"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// ReadProjection es lo que los endpoints de lectura necesitan de la proyección
// local: la autorización de un canal (para marcarlo) y los canales que el
// usuario ve (para saber cuáles tienen no leídos). *repository.ProjectionStore
// la implementa.
type ReadProjection interface {
	Authorization
	ActiveServers(ctx context.Context, userID string) ([]string, error)
	TextChannels(ctx context.Context, serverIDs []string) ([]domain.Channel, error)
	// MentionContext son los roles y la fecha de ingreso del usuario en cada
	// servidor que ve, para contar sus menciones (SCRUM-47).
	MentionContext(ctx context.Context, userID string) (map[string]domain.MentionContext, error)
}

// ReadMessages es lo que los endpoints de lectura necesitan de los mensajes.
// *repository.MessageStore la implementa.
type ReadMessages interface {
	Find(ctx context.Context, channelID, messageID string) (domain.Message, error)
	LastMessages(ctx context.Context, channelIDs []string) (map[string]domain.Message, error)
	// CountMentions cuenta los mensajes de un canal que mencionan al usuario
	// (SCRUM-47). Ver repository.MessageStore.CountMentions.
	CountMentions(ctx context.Context, channelID, userID string, roleIDs []string,
		after *domain.ReadState, since *time.Time, limit int64) (int, error)
}

// ReadStateStore es el estado de lectura persistido. *repository.ReadStateStore
// lo implementa.
type ReadStateStore interface {
	Advance(ctx context.Context, state domain.ReadState) (domain.ReadState, bool, error)
	ListByUser(ctx context.Context, userID string) ([]domain.ReadState, error)
	AdvanceMany(ctx context.Context, userID string, states []domain.ReadState) ([]domain.ReadState, error)
}

// ReadStatePublisher es lo que los endpoints de lectura necesitan del bus para
// avisarles a las otras sesiones del usuario. *bus.Publisher lo implementa.
type ReadStatePublisher interface {
	PublishReadStateUpdated(ctx context.Context, update bus.ReadStateUpdated, correlationID string) error
}

// NotificationSettingsReader es lo que el GET de no leídos necesita de las
// preferencias de notificación (SCRUM-78). *repository.NotificationSettingStore
// lo implementa.
type NotificationSettingsReader interface {
	ListByUser(ctx context.Context, userID string) ([]domain.NotificationSetting, error)
}

// maxMentionCount es hasta dónde se cuentan las menciones de un canal. El
// cliente muestra "99+", así que contar más es trabajo perdido (SCRUM-47).
const maxMentionCount = 100

// maxReadBody acota el body del PUT: lleva un UUID, no hay nada que leer más
// allá de unos cientos de bytes.
const maxReadBody = 1 << 10

// ReadStates atiende los endpoints de no leídos (SCRUM-75) y de marcar como
// leído (SCRUM-76).
type ReadStates struct {
	projection    ReadProjection
	messages      ReadMessages
	states        ReadStateStore
	publisher     ReadStatePublisher
	logger        *slog.Logger
	notifications NotificationSettingsReader
}

// ReadStatesOption configura un ReadStates.
type ReadStatesOption func(*ReadStates)

// WithNotificationSettings hace que el GET de no leídos resuelva el
// notificationLevel de cada canal con las preferencias del usuario (SCRUM-78).
// Sin esta opción las preferencias están apagadas: todos los canales salen con
// el nivel por defecto y nada falla. Por eso cmd/server/main.go la cablea; si
// se olvida, el síntoma es que las preferencias no se aplican.
func WithNotificationSettings(reader NotificationSettingsReader) ReadStatesOption {
	return func(h *ReadStates) { h.notifications = reader }
}

// NewReadStates arma los handlers. publisher es obligatorio: sin él, las otras
// sesiones del usuario no se enterarían de lo que leyó y nada lo señalaría.
func NewReadStates(
	projection ReadProjection, messages ReadMessages, states ReadStateStore, publisher ReadStatePublisher,
	logger *slog.Logger, opts ...ReadStatesOption,
) *ReadStates {
	h := &ReadStates{projection: projection, messages: messages, states: states, publisher: publisher, logger: logger}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

type readStateResponse struct {
	ChannelID         string    `json:"channelId"`
	ServerID          string    `json:"serverId"`
	LastReadMessageID string    `json:"lastReadMessageId"`
	LastReadAt        time.Time `json:"lastReadAt"`
}

type channelUnreadResponse struct {
	ChannelID     string `json:"channelId"`
	ServerID      string `json:"serverId"`
	LastMessageID string `json:"lastMessageId"`
	// LastMessageAt y LastReadAt existen para que el cliente pueda ordenar un
	// read-state.updated contra el último mensaje: los id son UUID v4, así que
	// solo con ellos no sabría cuál es anterior.
	LastMessageAt     time.Time  `json:"lastMessageAt"`
	LastReadMessageID *string    `json:"lastReadMessageId"`
	LastReadAt        *time.Time `json:"lastReadAt"`
	Unread            bool       `json:"unread"`
	// MentionCount es cuántos mensajes sin leer mencionan al usuario, hasta
	// maxMentionCount (SCRUM-47, y el CA3 de SCRUM-75). Cuenta mensajes y no
	// marcas, se calcula al leer, y no cuenta los propios ni los borrados.
	MentionCount int `json:"mentionCount"`
	// NotificationLevel es el nivel de aviso que rige en el canal, ya resuelto
	// entre el canal, el servidor y el silencio (SCRUM-77 y SCRUM-78). Un canal
	// silenciado sigue trayendo unread y mentionCount reales: silenciar no
	// marca nada como leído, solo deja de destacar.
	NotificationLevel string `json:"notificationLevel"`
}

func toReadStateResponse(s domain.ReadState) readStateResponse {
	return readStateResponse{
		ChannelID:         s.ChannelID,
		ServerID:          s.ServerID,
		LastReadMessageID: s.LastReadMessageID,
		LastReadAt:        s.LastReadAt.UTC(),
	}
}

// Unread atiende GET /users/me/unread: un elemento por cada canal de texto
// visible que tiene mensajes.
func (h *ReadStates) Unread(w http.ResponseWriter, r *http.Request) {
	userID, ok := requestUser(w, r)
	if !ok {
		return
	}

	snapshot, err := h.snapshot(r.Context(), userID)
	if err != nil {
		h.fail(w, r, "unread snapshot failed", err)
		return
	}
	if err := h.countMentions(r.Context(), userID, snapshot); err != nil {
		h.fail(w, r, "unread mention count failed", err)
		return
	}
	levels, err := h.notificationLevels(r.Context(), userID, snapshot)
	if err != nil {
		h.fail(w, r, "unread notification levels failed", err)
		return
	}

	data := make([]channelUnreadResponse, len(snapshot))
	for i, c := range snapshot {
		item := channelUnreadResponse{
			ChannelID:         c.channel.ID,
			ServerID:          c.channel.ServerID,
			LastMessageID:     c.last.ID,
			LastMessageAt:     c.last.CreatedAt.UTC(),
			Unread:            c.unread,
			MentionCount:      c.mentionCount,
			NotificationLevel: string(levels[c.channel.ID]),
		}
		if c.saved != nil {
			id := c.saved.LastReadMessageID
			at := c.saved.LastReadAt.UTC()
			item.LastReadMessageID = &id
			item.LastReadAt = &at
		}
		data[i] = item
	}
	writeJSON(w, map[string]any{"data": data})
}

// MarkRead atiende PUT /channels/{channelId}/read: deja leído el canal hasta
// el mensaje del body.
//
// Primero se autoriza y después se lee el body, en el mismo orden que el
// historial: quien no puede ver el canal recibe 403 o 404 sin que se le mire
// el pedido. Se pide VIEW_CHANNEL y no SEND_MESSAGES: leer no necesita poder
// escribir.
//
// Que el estado ya estuviera más adelante no es un error. Contesta 200 con el
// estado vigente, que es lo que el cliente necesita para quedar consistente.
func (h *ReadStates) MarkRead(w http.ResponseWriter, r *http.Request) {
	userID, ok := requestUser(w, r)
	if !ok {
		return
	}
	channelID := r.PathValue("channelId")

	channel, err := access.AuthorizeChannel(r.Context(), h.projection, channelID, userID, domain.PermissionViewChannel)
	switch {
	case err == nil:
	case errors.Is(err, domain.ErrChannelNotFound):
		problem.NotFound(w, r, "canal no encontrado")
		return
	case errors.Is(err, access.ErrForbidden):
		problem.Forbidden(w, r, "no tenés permiso para ver este canal")
		return
	default:
		h.fail(w, r, "authorize channel failed", err)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxReadBody)
	var body struct {
		MessageID string `json:"messageId"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		problem.BadRequest(w, r, "el body debe ser un JSON con messageId")
		return
	}
	messageID, err := uuid.Parse(body.MessageID)
	if err != nil {
		problem.BadRequest(w, r, "messageId debe ser un UUID válido")
		return
	}

	msg, err := h.messages.Find(r.Context(), channelID, messageID.String())
	if errors.Is(err, domain.ErrMessageNotFound) {
		problem.NotFound(w, r, "mensaje no encontrado en este canal")
		return
	}
	if err != nil {
		h.fail(w, r, "find message failed", err)
		return
	}

	current, applied, err := h.states.Advance(r.Context(), readStateOf(userID, channel, msg))
	if err != nil {
		h.fail(w, r, "advance read state failed", err)
		return
	}
	// Si no avanzó, las otras sesiones ya saben algo igual o más nuevo.
	if applied {
		h.publish(r, userID, []domain.ReadState{current})
	}
	writeJSON(w, map[string]any{"data": toReadStateResponse(current)})
}

// MarkAllRead atiende PUT /users/me/read-all: deja leído todo lo que hoy figura
// como no leído, en todos los servidores (CA2 de SCRUM-76).
//
// Solo avanza los canales que figuraban no leídos. Uno cuyo último mensaje es
// del propio usuario ya se ve leído, y tocarlo haría que "no había nada para
// leer" respondiera con estados y publicara avisos de balde.
func (h *ReadStates) MarkAllRead(w http.ResponseWriter, r *http.Request) {
	userID, ok := requestUser(w, r)
	if !ok {
		return
	}

	snapshot, err := h.snapshot(r.Context(), userID)
	if err != nil {
		h.fail(w, r, "read-all snapshot failed", err)
		return
	}

	var toRead []domain.ReadState
	for _, c := range snapshot {
		if c.unread {
			toRead = append(toRead, readStateOf(userID, c.channel, c.last))
		}
	}
	changed, err := h.states.AdvanceMany(r.Context(), userID, toRead)
	if err != nil {
		h.fail(w, r, "advance read states failed", err)
		return
	}
	// Todos en un solo evento: "marcar todo" es una sola acción del usuario, y
	// un evento por canal sería un frame por canal en cada sesión.
	if len(changed) > 0 {
		h.publish(r, userID, changed)
	}

	data := make([]readStateResponse, len(changed))
	for i, s := range changed {
		data[i] = toReadStateResponse(s)
	}
	writeJSON(w, map[string]any{"data": data})
}

// publish les cuenta a las otras sesiones del usuario lo que acaba de leer.
//
// Un fallo se loguea y el PUT responde igual: el estado ya está guardado, así
// que el pedido salió bien, y la otra sesión lo recupera cuando vuelva a pedir
// los no leídos al reconectar.
//
// Sin la cancelación del pedido: si el cliente corta justo después de que se
// guardó, sus otras sesiones igual tienen que enterarse. El tiempo lo acota el
// PublishTimeout del cliente de pubsub.
func (h *ReadStates) publish(r *http.Request, userID string, states []domain.ReadState) {
	entries := make([]realtime.ReadStateEntry, len(states))
	for i, s := range states {
		entries[i] = realtime.ReadStateEntry{
			ChannelID:         s.ChannelID,
			ServerID:          s.ServerID,
			LastReadMessageID: s.LastReadMessageID,
			LastReadAt:        s.LastReadAt.UTC(),
		}
	}
	correlationID := r.Header.Get("X-Correlation-Id")
	update := bus.ReadStateUpdated{UserID: userID, States: entries}
	if err := h.publisher.PublishReadStateUpdated(context.WithoutCancel(r.Context()), update, correlationID); err != nil {
		h.logger.ErrorContext(r.Context(), "publish chat.read-state.updated failed",
			"correlationId", correlationID,
			"states", len(entries),
			"error", err,
		)
	}
}

// channelStatus es el estado de un canal visible para el usuario: su último
// mensaje, hasta dónde leyó y si le falta leer.
type channelStatus struct {
	channel domain.Channel
	last    domain.Message
	saved   *domain.ReadState
	unread  bool
	// mentionCount lo completa countMentions, solo para el GET de no leídos.
	mentionCount int
}

// snapshot arma el estado de cada canal de texto que el usuario ve y que tiene
// mensajes, ordenado por canal para que la respuesta sea estable.
//
// Los canales salen de ActiveServers, que ya exige membresía activa con
// VIEW_CHANNEL: un servidor que el usuario no puede ver no aparece ni cuenta
// para ningún indicador.
func (h *ReadStates) snapshot(ctx context.Context, userID string) ([]channelStatus, error) {
	servers, err := h.projection.ActiveServers(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("active servers: %w", err)
	}
	channels, err := h.projection.TextChannels(ctx, servers)
	if err != nil {
		return nil, fmt.Errorf("text channels: %w", err)
	}
	ids := make([]string, len(channels))
	for i, c := range channels {
		ids[i] = c.ID
	}
	lastByChannel, err := h.messages.LastMessages(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("last messages: %w", err)
	}
	saved, err := h.states.ListByUser(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("read states: %w", err)
	}
	savedByChannel := make(map[string]*domain.ReadState, len(saved))
	for i := range saved {
		savedByChannel[saved[i].ChannelID] = &saved[i]
	}

	out := make([]channelStatus, 0, len(channels))
	for _, ch := range channels {
		last, ok := lastByChannel[ch.ID]
		if !ok {
			continue
		}
		st := savedByChannel[ch.ID]
		out = append(out, channelStatus{channel: ch, last: last, saved: st, unread: isUnread(userID, ch, last, st)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].channel.ID < out[j].channel.ID })
	return out, nil
}

// countMentions completa mentionCount de cada canal no leído (SCRUM-47).
//
// Un canal leído tiene 0 sin consultar nada: no hay mensajes después de lo
// leído. Para los demás es una cuenta por canal, con los roles que el usuario
// tiene hoy en ese servidor (por eso el contador puede diferir de los `mention`
// que recibió en vivo si ganó o perdió un rol: se corrige en el siguiente GET).
//
// La cuenta arranca en lo último leído y, además, cuando el usuario entró al
// servidor: un @everyone anterior no le llega a quien acaba de entrar, tampoco
// si ya había leído el canal en una membresía anterior.
//
// Va aparte de snapshot porque "marcar todo como leído" también lo usa y no
// necesita contar nada.
func (h *ReadStates) countMentions(ctx context.Context, userID string, snapshot []channelStatus) error {
	var contexts map[string]domain.MentionContext
	for i := range snapshot {
		c := &snapshot[i]
		if !c.unread {
			continue
		}
		if contexts == nil {
			var err error
			if contexts, err = h.projection.MentionContext(ctx, userID); err != nil {
				return fmt.Errorf("mention context: %w", err)
			}
		}
		mc := contexts[c.channel.ServerID]
		n, err := h.messages.CountMentions(ctx, c.channel.ID, userID, mc.RoleIDs, c.saved, mc.JoinedAt, maxMentionCount)
		if err != nil {
			return fmt.Errorf("count mentions of channel %s: %w", c.channel.ID, err)
		}
		c.mentionCount = n
	}
	return nil
}

// notificationLevels resuelve el nivel de aviso de cada canal del snapshot con
// las preferencias del usuario (SCRUM-77 y SCRUM-78): una sola consulta por
// pedido, no una por canal.
//
// Sin la opción WithNotificationSettings, o sin canales, no consulta nada y
// todos salen con el nivel por defecto. "Marcar todo como leído" no lo usa: no
// devuelve niveles, igual que no cuenta menciones.
func (h *ReadStates) notificationLevels(
	ctx context.Context, userID string, snapshot []channelStatus,
) (map[string]domain.NotificationLevel, error) {
	levels := make(map[string]domain.NotificationLevel, len(snapshot))
	var servers, channels map[string]*domain.NotificationSetting
	if h.notifications != nil && len(snapshot) > 0 {
		saved, err := h.notifications.ListByUser(ctx, userID)
		if err != nil {
			return nil, fmt.Errorf("notification settings: %w", err)
		}
		servers = make(map[string]*domain.NotificationSetting)
		channels = make(map[string]*domain.NotificationSetting)
		for i := range saved {
			switch saved[i].ScopeType {
			case domain.ScopeServer:
				servers[saved[i].ScopeID] = &saved[i]
			case domain.ScopeChannel:
				channels[saved[i].ScopeID] = &saved[i]
			}
		}
	}
	for _, c := range snapshot {
		levels[c.channel.ID] = domain.ResolveNotificationLevel(servers[c.channel.ServerID], channels[c.channel.ID])
	}
	return levels, nil
}

// isUnread: el último mensaje es de otro y está después de lo leído. Un canal
// sin estado de lectura cuenta como no leído, y uno cuyo último mensaje es del
// propio usuario nunca lo es: nadie tiene que "leer" lo que acaba de escribir.
func isUnread(userID string, ch domain.Channel, last domain.Message, saved *domain.ReadState) bool {
	if last.AuthorID == userID {
		return false
	}
	if saved == nil {
		return true
	}
	return readStateOf(userID, ch, last).Advances(*saved)
}

// readStateOf es el estado de lectura que deja al usuario al día hasta msg.
func readStateOf(userID string, ch domain.Channel, msg domain.Message) domain.ReadState {
	return domain.ReadState{
		UserID:            userID,
		ChannelID:         ch.ID,
		ServerID:          ch.ServerID,
		LastReadMessageID: msg.ID,
		LastReadAt:        msg.CreatedAt,
	}
}

// requestUser lee la identidad que puso el gateway. Contesta 401 y devuelve
// false si falta o no es un UUID.
func requestUser(w http.ResponseWriter, r *http.Request) (string, bool) {
	id, err := uuid.Parse(r.Header.Get("X-User-Id"))
	if err != nil {
		problem.Unauthorized(w, r, "falta X-User-Id o no es válido")
		return "", false
	}
	return id.String(), true
}

// fail loguea la causa con el correlationId y contesta un 500 genérico: el
// motivo va a los logs, no al cuerpo de la respuesta.
func (h *ReadStates) fail(w http.ResponseWriter, r *http.Request, msg string, err error) {
	h.logger.ErrorContext(r.Context(), msg,
		"correlationId", r.Header.Get("X-Correlation-Id"),
		"channelId", r.PathValue("channelId"),
		"error", err,
	)
	problem.Internal(w, r)
}
