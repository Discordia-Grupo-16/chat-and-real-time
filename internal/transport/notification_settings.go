package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/access"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/problem"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// NotificationProjection es lo que los endpoints de preferencias necesitan de la
// proyección local: la autorización de un canal y la membresía en un servidor.
// *repository.ProjectionStore la implementa.
type NotificationProjection interface {
	Authorization
	// IsActiveMember es false si el servidor está borrado.
	IsActiveMember(ctx context.Context, serverID, userID string) (bool, error)
	// MemberServers son los servidores donde el usuario es miembro activo, sin
	// mirar permisos: un ajuste no depende de poder ver los canales.
	MemberServers(ctx context.Context, userID string) ([]string, error)
}

// NotificationSettingsStore es lo que los endpoints de preferencias necesitan
// de la persistencia. *repository.NotificationSettingStore lo implementa.
type NotificationSettingsStore interface {
	Put(ctx context.Context, setting domain.NotificationSetting) (domain.NotificationSetting, bool, error)
	Delete(ctx context.Context, userID string, scope domain.NotificationScope, scopeID string) (domain.NotificationSetting, bool, error)
	ListByUser(ctx context.Context, userID string) ([]domain.NotificationSetting, error)
}

// NotificationSettingsPublisher es lo que los endpoints de preferencias
// necesitan del bus para avisarles a las otras sesiones del usuario.
// *bus.Publisher lo implementa.
type NotificationSettingsPublisher interface {
	PublishNotificationSettingsUpdated(ctx context.Context, update bus.NotificationSettingsUpdated, correlationID string) error
}

// NotificationSettings atiende los endpoints de preferencias de notificación
// (SCRUM-78) y de silenciar (SCRUM-77), que son el mismo modelo.
type NotificationSettings struct {
	projection NotificationProjection
	store      NotificationSettingsStore
	publisher  NotificationSettingsPublisher
	logger     *slog.Logger
}

// NewNotificationSettings arma los handlers. publisher es obligatorio: sin él,
// las otras sesiones del usuario no se enterarían de lo que cambió y nada lo
// señalaría.
func NewNotificationSettings(
	projection NotificationProjection, store NotificationSettingsStore,
	publisher NotificationSettingsPublisher, logger *slog.Logger,
) *NotificationSettings {
	return &NotificationSettings{projection: projection, store: store, publisher: publisher, logger: logger}
}

// notificationSettingBody es el body de un PUT. level es un RawMessage para
// distinguir "falta" (nil, 400) de "null" (hereda, válido); muted es un puntero
// por lo mismo.
type notificationSettingBody struct {
	Level json.RawMessage `json:"level"`
	Muted *bool           `json:"muted"`
}

func toNotificationEntry(s domain.NotificationSetting) realtime.NotificationSettingEntry {
	var level *string
	if s.Level != nil {
		l := string(*s.Level)
		level = &l
	}
	return realtime.NotificationSettingEntry{
		ScopeType: string(s.ScopeType),
		ScopeID:   s.ScopeID,
		ServerID:  s.ServerID,
		Level:     level,
		Muted:     s.Muted,
		UpdatedAt: s.UpdatedAt.UTC(),
	}
}

// List atiende GET /users/me/notification-settings: los ajustes guardados de
// servidores donde el usuario sigue siendo miembro activo. Un alcance que no
// aparece usa el valor por defecto.
//
// El filtro cubre el rato entre que el usuario deja un servidor y chat procesa
// el community.member.left, que es quien borra sus ajustes.
func (h *NotificationSettings) List(w http.ResponseWriter, r *http.Request) {
	userID, ok := requestUser(w, r)
	if !ok {
		return
	}

	servers, err := h.projection.MemberServers(r.Context(), userID)
	if err != nil {
		h.fail(w, r, "list member servers failed", err)
		return
	}
	saved, err := h.store.ListByUser(r.Context(), userID)
	if err != nil {
		h.fail(w, r, "list notification settings failed", err)
		return
	}

	member := make(map[string]bool, len(servers))
	for _, s := range servers {
		member[s] = true
	}
	data := make([]realtime.NotificationSettingEntry, 0, len(saved))
	for _, s := range saved {
		if member[s.ServerID] {
			data = append(data, toNotificationEntry(s))
		}
	}
	writeJSON(w, map[string]any{"data": data})
}

// PutServer atiende PUT /users/me/notification-settings/servers/{serverId}.
func (h *NotificationSettings) PutServer(w http.ResponseWriter, r *http.Request) {
	userID, ok := requestUser(w, r)
	if !ok {
		return
	}
	serverID, ok := pathUUID(w, r, "serverId")
	if !ok {
		return
	}
	if !h.requireMember(w, r, serverID, userID) {
		return
	}
	level, muted, ok := readNotificationBody(w, r)
	if !ok {
		return
	}
	h.put(w, r, domain.NotificationSetting{
		UserID: userID, ScopeType: domain.ScopeServer, ScopeID: serverID, ServerID: serverID,
		Level: level, Muted: muted,
	})
}

// DeleteServer atiende DELETE /users/me/notification-settings/servers/{serverId}:
// el servidor vuelve al valor por defecto. No toca los ajustes de sus canales.
func (h *NotificationSettings) DeleteServer(w http.ResponseWriter, r *http.Request) {
	userID, ok := requestUser(w, r)
	if !ok {
		return
	}
	serverID, ok := pathUUID(w, r, "serverId")
	if !ok {
		return
	}
	if !h.requireMember(w, r, serverID, userID) {
		return
	}
	h.remove(w, r, userID, domain.ScopeServer, serverID)
}

// PutChannel atiende PUT /users/me/notification-settings/channels/{channelId}.
//
// Primero se autoriza y después se lee el body, en el mismo orden que el resto:
// quien no puede ver el canal recibe 403 o 404 sin que se le mire el pedido.
// Solo un canal de texto tiene mensajes que avisar.
func (h *NotificationSettings) PutChannel(w http.ResponseWriter, r *http.Request) {
	userID, ok := requestUser(w, r)
	if !ok {
		return
	}
	channelID, ok := pathUUID(w, r, "channelId")
	if !ok {
		return
	}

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
	if channel.Type != domain.ChannelTypeText {
		problem.BadRequest(w, r, "solo un canal de texto tiene preferencias de notificación")
		return
	}

	level, muted, ok := readNotificationBody(w, r)
	if !ok {
		return
	}
	h.put(w, r, domain.NotificationSetting{
		UserID: userID, ScopeType: domain.ScopeChannel, ScopeID: channelID, ServerID: channel.ServerID,
		Level: level, Muted: muted,
	})
}

// DeleteChannel atiende DELETE /users/me/notification-settings/channels/{channelId}:
// el canal vuelve a heredar del servidor.
//
// No pide VIEW_CHANNEL ni mira el canal en la proyección: quien perdió el
// acceso, o cuyo canal se borró, tiene que poder limpiar lo que guardó. Un
// ajuste de otro usuario no se puede tocar, porque el _id lleva el userId.
func (h *NotificationSettings) DeleteChannel(w http.ResponseWriter, r *http.Request) {
	userID, ok := requestUser(w, r)
	if !ok {
		return
	}
	channelID, ok := pathUUID(w, r, "channelId")
	if !ok {
		return
	}
	h.remove(w, r, userID, domain.ScopeChannel, channelID)
}

// put guarda el ajuste y, si cambió algo, les avisa a las otras sesiones. Un PUT
// repetido contesta 200 con lo vigente y no publica.
func (h *NotificationSettings) put(w http.ResponseWriter, r *http.Request, setting domain.NotificationSetting) {
	setting.UpdatedAt = time.Now()
	current, changed, err := h.store.Put(r.Context(), setting)
	if err != nil {
		h.fail(w, r, "put notification setting failed", err)
		return
	}
	entry := toNotificationEntry(current)
	if changed {
		h.publish(r, setting.UserID, entry)
	}
	writeJSON(w, map[string]any{"data": entry})
}

// remove borra el ajuste y, si había uno, les avisa a las otras sesiones con el
// valor por defecto. Sin ajuste contesta 204 igual y no publica.
func (h *NotificationSettings) remove(
	w http.ResponseWriter, r *http.Request, userID string, scope domain.NotificationScope, scopeID string,
) {
	deleted, ok, err := h.store.Delete(r.Context(), userID, scope, scopeID)
	if err != nil {
		h.fail(w, r, "delete notification setting failed", err)
		return
	}
	if ok {
		// El serverId sale del ajuste borrado: el del canal puede estar ya
		// borrado de la proyección.
		deleted.Level = nil
		deleted.Muted = false
		deleted.UpdatedAt = time.Now()
		h.publish(r, userID, toNotificationEntry(deleted))
	}
	w.WriteHeader(http.StatusNoContent)
}

// requireMember contesta 403 si el usuario no es miembro activo del servidor.
func (h *NotificationSettings) requireMember(w http.ResponseWriter, r *http.Request, serverID, userID string) bool {
	member, err := h.projection.IsActiveMember(r.Context(), serverID, userID)
	if err != nil {
		h.fail(w, r, "read membership projection failed", err)
		return false
	}
	if !member {
		problem.Forbidden(w, r, "no sos miembro de este servidor")
		return false
	}
	return true
}

// publish les cuenta a las otras sesiones del usuario lo que acaba de cambiar.
//
// Un fallo se loguea y el pedido responde igual: el ajuste ya está guardado, así
// que salió bien, y la otra sesión lo recupera con el GET cuando reconecte.
//
// Sin la cancelación del pedido: si el cliente corta justo después de que se
// guardó, sus otras sesiones igual tienen que enterarse. El tiempo lo acota el
// PublishTimeout del cliente de pubsub.
func (h *NotificationSettings) publish(r *http.Request, userID string, entry realtime.NotificationSettingEntry) {
	correlationID := r.Header.Get("X-Correlation-Id")
	update := bus.NotificationSettingsUpdated{UserID: userID, Setting: entry}
	if err := h.publisher.PublishNotificationSettingsUpdated(context.WithoutCancel(r.Context()), update, correlationID); err != nil {
		h.logger.ErrorContext(r.Context(), "publish chat.notification-settings.updated failed",
			"correlationId", correlationID,
			"scopeType", entry.ScopeType,
			"scopeId", entry.ScopeID,
			"error", err,
		)
	}
}

// fail loguea la causa con el correlationId y contesta un 500 genérico: el
// motivo va a los logs, no al cuerpo de la respuesta.
func (h *NotificationSettings) fail(w http.ResponseWriter, r *http.Request, msg string, err error) {
	h.logger.ErrorContext(r.Context(), msg,
		"correlationId", r.Header.Get("X-Correlation-Id"),
		"serverId", r.PathValue("serverId"),
		"channelId", r.PathValue("channelId"),
		"error", err,
	)
	problem.Internal(w, r)
}

// pathUUID lee un id de la ruta y lo devuelve canónico. Contesta 400 y devuelve
// false si no es un UUID.
func pathUUID(w http.ResponseWriter, r *http.Request, name string) (string, bool) {
	id, err := uuid.Parse(r.PathValue(name))
	if err != nil {
		problem.BadRequest(w, r, name+" debe ser un UUID válido")
		return "", false
	}
	return id.String(), true
}

// readNotificationBody lee y valida el body de un PUT: los dos campos son
// obligatorios, level puede ser null y tiene que ser uno de los tres niveles.
func readNotificationBody(w http.ResponseWriter, r *http.Request) (*domain.NotificationLevel, bool, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, maxReadBody)
	var body notificationSettingBody
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		problem.BadRequest(w, r, "el body debe ser un JSON con level y muted")
		return nil, false, false
	}
	if body.Level == nil || body.Muted == nil {
		problem.BadRequest(w, r, "level y muted son obligatorios")
		return nil, false, false
	}

	if bytes.Equal(bytes.TrimSpace(body.Level), []byte("null")) {
		return nil, *body.Muted, true
	}
	var raw string
	if err := json.Unmarshal(body.Level, &raw); err != nil {
		problem.BadRequest(w, r, "level debe ser all, mentions, none o null")
		return nil, false, false
	}
	level, err := domain.ParseNotificationLevel(raw)
	if err != nil {
		problem.BadRequest(w, r, "level debe ser all, mentions, none o null")
		return nil, false, false
	}
	return &level, *body.Muted, true
}
