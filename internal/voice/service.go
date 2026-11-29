package voice

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/access"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// Service emite tokens de voz y corta llamadas por pérdida de acceso.
type Service struct {
	auth       access.Projection
	sessions   SessionStore
	signer     TokenSigner
	rooms      RoomAdmin
	roster     RosterStore
	publisher  ParticipantsPublisher
	apiTimeout time.Duration
	now        func() time.Time
	logger     *slog.Logger
}

// Option configura un Service.
type Option func(*Service)

// WithLiveKit habilita la voz. Sin esta opción, IssueToken devuelve
// domain.ErrVoiceUnavailable. apiTimeout limita cada llamada a la API de
// salas.
func WithLiveKit(signer TokenSigner, rooms RoomAdmin, apiTimeout time.Duration) Option {
	return func(s *Service) {
		s.signer = signer
		s.rooms = rooms
		s.apiTimeout = apiTimeout
	}
}

// WithRoster habilita el roster de participantes (SCRUM-54): SyncRoom guarda
// ahí la foto de la sala y OnChannelDeleted la borra. Va en el constructor,
// antes de arrancar los consumidores del bus, porque OnChannelDeleted corre
// desde ellos. Sin esta opción, SyncRoom no hace nada y OnChannelDeleted no
// toca el roster.
func WithRoster(roster RosterStore) Option {
	return func(s *Service) {
		s.roster = roster
	}
}

// SetPublisher le da a SyncRoom el publisher de chat.voice.participants-changed.
// No puede ir en el constructor: el publisher se arma sobre el cliente que
// devuelve bus.Start, y bus.Start necesita este servicio para registrar los
// consumidores.
//
// Se llama una sola vez, después de bus.Start y antes de servir requests: solo
// lo lee SyncRoom, que solo llama el handler del webhook, así que no necesita
// sincronización. Sin publisher, SyncRoom no hace nada.
func (s *Service) SetPublisher(publisher ParticipantsPublisher) {
	s.publisher = publisher
}

// WithClock reemplaza el reloj, para los tests. Default: time.Now.
func WithClock(now func() time.Time) Option {
	return func(s *Service) {
		s.now = now
	}
}

// WithLogger reemplaza el logger. Default: slog.Default().
func WithLogger(logger *slog.Logger) Option {
	return func(s *Service) {
		s.logger = logger
	}
}

// New arma el servicio con la proyección de autorización y el registro de
// sesiones. La voz queda deshabilitada salvo que se pase WithLiveKit.
func New(auth access.Projection, sessions SessionStore, opts ...Option) *Service {
	s := &Service{
		auth:     auth,
		sessions: sessions,
		now:      time.Now,
		logger:   slog.Default(),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// MemberLeft es un community.member.left ya parseado.
type MemberLeft struct {
	ServerID   string
	UserID     string
	Reason     domain.VoiceDisconnectReason
	OccurredAt time.Time // el del envelope
}

// UserSuspended es un identity.user.suspended ya parseado.
type UserSuspended struct {
	UserID     string
	OccurredAt time.Time // el del envelope
}

// ServerSuspended es un community.server.suspended ya parseado.
type ServerSuspended struct {
	ServerID   string
	OccurredAt time.Time // el del envelope
}

// PermissionsChanged es un community.member.permissions-changed ya parseado.
type PermissionsChanged struct {
	ServerID   string
	Members    []MemberPermissions // nunca nil
	OccurredAt time.Time           // el del envelope
}

// MemberPermissions es una entrada de PermissionsChanged, sin tags JSON.
type MemberPermissions struct {
	UserID      string
	Permissions int64 // bitmask de servidor ya resuelto por community (ADR-0011)
}

// MuteChanged es un community.member.muted o .unmuted ya parseado (SCRUM-71).
// No dice cuál de los dos era: OnMuteChanged relee el estado de la proyección.
type MuteChanged struct {
	ServerID string
	UserID   string
}

// joinPermissions son los permisos de servidor que pide estar en un canal de
// voz.
const joinPermissions = domain.PermissionViewChannel | domain.PermissionConnect

// revocationLeeway es cuánto antes de la firma nueva corta la revocación de
// los tokens de la sala anterior, para que el token recién firmado no quede
// alcanzado aunque los relojes de chat y LiveKit difieran un poco.
const revocationLeeway = time.Second

// IssueToken autoriza a userID en channelID y le firma un token para la sala
// del canal (CA1 y CA2 de SCRUM-51, Unirse a canal de voz de servidor). Si
// tenía otra sala, lo saca de ella (CA3 de SCRUM-51); si eso falla, lo
// registra con correlationID y entrega el token igual, para no bloquear la
// unión.
//
// Un miembro silenciado (SCRUM-71) entra a la llamada: el token le deja
// escuchar pero no publicar. Es el estado de ese momento; si el silencio cambia
// después, lo cambia OnMuteChanged o RefreshPublishPermission.
//
// Devuelve domain.ErrVoiceUnavailable, domain.ErrChannelNotFound,
// access.ErrForbidden, domain.ErrNotVoiceChannel o un error de
// infraestructura.
func (s *Service) IssueToken(ctx context.Context, userID, channelID, correlationID string) (domain.VoiceToken, error) {
	if !s.isVoiceEnabled() {
		return domain.VoiceToken{}, domain.ErrVoiceUnavailable
	}

	channel, member, err := s.authorizeVoiceChannel(ctx, userID, channelID)
	if err != nil {
		return domain.VoiceToken{}, err
	}

	now := s.now().UTC()
	previous, err := s.sessions.Swap(ctx, domain.VoiceSession{
		UserID:    userID,
		ChannelID: channel.ID,
		ServerID:  channel.ServerID,
		JoinedAt:  now,
	})
	if err != nil {
		return domain.VoiceToken{}, fmt.Errorf("swap voice session: %w", err)
	}
	if previous != nil && previous.ChannelID != channel.ID {
		s.evictFromPreviousRoom(ctx, *previous, now, correlationID)
	}

	token, err := s.signer.Sign(userID, channel.ID, !member.IsMuted(now))
	if err != nil {
		return domain.VoiceToken{}, fmt.Errorf("sign voice token: %w", err)
	}
	return token, nil
}

// RefreshPublishPermission vuelve a evaluar si userID puede publicar en la sala
// de channelID y se lo aplica en LiveKit (SCRUM-71). No le cree nada al
// cliente: lee su silencio de la proyección. Llamarlo de más no cambia nada.
// Si el usuario no está en la sala, LiveKit responde "no encontrado" y es éxito.
//
// Hace las mismas validaciones y devuelve los mismos errores que IssueToken.
func (s *Service) RefreshPublishPermission(ctx context.Context, userID, channelID, correlationID string) (domain.VoicePublishState, error) {
	if !s.isVoiceEnabled() {
		return domain.VoicePublishState{}, domain.ErrVoiceUnavailable
	}

	channel, member, err := s.authorizeVoiceChannel(ctx, userID, channelID)
	if err != nil {
		return domain.VoicePublishState{}, err
	}

	state := publishState(member, s.now().UTC())
	if err := s.setPublishPermission(ctx, channel.ID, userID, state); err != nil {
		return domain.VoicePublishState{}, err
	}
	s.logger.DebugContext(ctx, "voice publish permission refreshed",
		"correlationId", correlationID,
		"userId", userID,
		"channelId", channel.ID,
		"canPublish", state.CanPublish,
	)
	return state, nil
}

// authorizeVoiceChannel es lo que pide estar en un canal de voz: miembro con
// joinPermissions, servidor no suspendido y canal de voz. Devuelve también la
// membresía que leyó, para mirar el silencio sin leerla de nuevo.
func (s *Service) authorizeVoiceChannel(ctx context.Context, userID, channelID string) (domain.Channel, domain.MemberAccess, error) {
	channel, member, err := access.AuthorizeChannelMember(ctx, s.auth, channelID, userID, joinPermissions)
	if err != nil {
		return domain.Channel{}, domain.MemberAccess{}, err
	}
	suspended, err := s.auth.IsServerSuspended(ctx, channel.ServerID)
	if err != nil {
		return domain.Channel{}, domain.MemberAccess{}, fmt.Errorf("check server suspension: %w", err)
	}
	if suspended {
		return domain.Channel{}, domain.MemberAccess{}, access.ErrForbidden
	}
	if channel.Type != domain.ChannelTypeVoice {
		return domain.Channel{}, domain.MemberAccess{}, domain.ErrNotVoiceChannel
	}
	return channel, member, nil
}

// publishState dice si member puede publicar en now. La comparación vive en
// MemberAccess.IsMuted; RemainingSeconds es el techo de lo que falta, para que
// el cliente no reintente un instante antes de tiempo.
func publishState(member domain.MemberAccess, now time.Time) domain.VoicePublishState {
	if !member.IsMuted(now) {
		return domain.VoicePublishState{CanPublish: true}
	}
	until := member.MutedUntil.UTC()
	return domain.VoicePublishState{
		CanPublish:       false,
		MutedUntil:       &until,
		RemainingSeconds: int(math.Ceil(until.Sub(now).Seconds())),
	}
}

// setPublishPermission aplica state en LiveKit sobre la sala roomName.
func (s *Service) setPublishPermission(ctx context.Context, roomName, userID string, state domain.VoicePublishState) error {
	ctx, cancel := context.WithTimeout(ctx, s.apiTimeout)
	defer cancel()
	err := s.rooms.SetPublishPermission(ctx, PublishPermission{
		RoomName:   roomName,
		Identity:   userID,
		CanPublish: state.CanPublish,
		MutedUntil: state.MutedUntil,
	})
	if err != nil {
		return fmt.Errorf("set publish permission: %w", err)
	}
	return nil
}

// evictFromPreviousRoom saca al usuario de la sala anterior. Un fallo se
// registra y no se devuelve: la unión nueva sigue igual.
func (s *Service) evictFromPreviousRoom(ctx context.Context, previous domain.VoiceSession, now time.Time, correlationID string) {
	ctx, cancel := context.WithTimeout(ctx, s.apiTimeout)
	defer cancel()

	err := s.rooms.Evict(ctx, Eviction{
		RoomName:     previous.ChannelID,
		Identity:     previous.UserID,
		Reason:       domain.VoiceDisconnectReasonOtherDevice,
		RevokeBefore: now.Add(-revocationLeeway),
	})
	if err != nil {
		s.logger.WarnContext(ctx, "evict from previous voice room failed",
			"correlationId", correlationID,
			"userId", previous.UserID,
			"channelId", previous.ChannelID,
			"error", err,
		)
	}
}

// isVoiceEnabled dice si se configuró LiveKit con WithLiveKit.
func (s *Service) isVoiceEnabled() bool {
	return s.signer != nil && s.rooms != nil
}

// isRosterEnabled dice si hay roster (WithRoster) y publisher (SetPublisher).
func (s *Service) isRosterEnabled() bool {
	return s.roster != nil && s.publisher != nil
}

// SyncRoom relee quién está en la sala roomName, guarda esa foto y la publica
// (SCRUM-54). El webhook de LiveKit solo dispara esto: no se aplica el delta
// del evento, se lee la sala entera, así un aviso perdido o repetido lo
// corrige el siguiente (W1).
//
// Una sala que no es un canal de voz conocido, o una voz sin configurar,
// devuelve nil: no hay a quién avisar. Cualquier otro error se devuelve para
// que el handler responda 500 y LiveKit reintente (W4), también el de la
// publicación: si se lo tragara, Mongo quedaría bien pero ningún cliente se
// enteraría hasta recargar.
func (s *Service) SyncRoom(ctx context.Context, roomName, correlationID string) error {
	if !s.isVoiceEnabled() || !s.isRosterEnabled() {
		return nil
	}

	channel, err := s.auth.Channel(ctx, roomName)
	if errors.Is(err, domain.ErrChannelNotFound) {
		s.logger.DebugContext(ctx, "voice room sync skipped: unknown channel",
			"correlationId", correlationID, "channelId", roomName)
		return nil
	}
	if err != nil {
		return fmt.Errorf("read channel projection: %w", err)
	}
	if channel.Type != domain.ChannelTypeVoice {
		s.logger.DebugContext(ctx, "voice room sync skipped: not a voice channel",
			"correlationId", correlationID, "channelId", channel.ID)
		return nil
	}

	// La hora se toma antes de llamar a LiveKit (W7): la foto no puede ser más
	// nueva que el momento en que se pidió. Se trunca a milisegundos, la
	// precisión de Mongo, para que el frame y el snapshot lleven el mismo valor.
	syncedAt := s.now().UTC().Truncate(time.Millisecond)

	listCtx, cancel := context.WithTimeout(ctx, s.apiTimeout)
	defer cancel()
	participants, err := s.rooms.ListParticipants(listCtx, channel.ID)
	if err != nil {
		return fmt.Errorf("list voice room participants: %w", err)
	}

	room := domain.VoiceRoom{
		ChannelID:    channel.ID,
		ServerID:     channel.ServerID,
		Participants: participants,
		SyncedAt:     syncedAt,
	}
	applied, err := s.roster.Save(ctx, room)
	if err != nil {
		return fmt.Errorf("save voice room: %w", err)
	}
	if !applied {
		s.logger.DebugContext(ctx, "voice room snapshot discarded: a newer one is stored",
			"correlationId", correlationID, "channelId", channel.ID)
		return nil
	}

	if err := s.publisher.PublishVoiceParticipantsChanged(ctx, room, correlationID); err != nil {
		return fmt.Errorf("publish voice participants changed: %w", err)
	}
	return nil
}

// OnMemberLeft corta la llamada de quien dejó el servidor, si su sesión de
// voz es de ese servidor y empezó antes del evento. Un error de LiveKit se
// devuelve, para que el evento se reintente.
func (s *Service) OnMemberLeft(ctx context.Context, e MemberLeft) error {
	return s.cutSession(ctx, e.UserID, e.OccurredAt, e.Reason, func(session domain.VoiceSession) bool {
		return session.ServerID == e.ServerID
	})
}

// OnChannelDeleted corta a todos los participantes del canal borrado y borra
// sus sesiones y la foto de su sala (W8: el roster solo se borra con el canal). Un error de LiveKit se devuelve, para que el evento se
// reintente.
func (s *Service) OnChannelDeleted(ctx context.Context, channelID string) error {
	if !s.isVoiceEnabled() {
		return nil
	}

	roomCtx, cancel := context.WithTimeout(ctx, s.apiTimeout)
	defer cancel()
	if err := s.rooms.DeleteRoom(roomCtx, channelID); err != nil {
		return fmt.Errorf("delete voice room: %w", err)
	}
	if s.roster != nil {
		if err := s.roster.DeleteByChannel(ctx, channelID); err != nil {
			return fmt.Errorf("delete voice room snapshot: %w", err)
		}
	}
	if err := s.sessions.DeleteByChannel(ctx, channelID); err != nil {
		return fmt.Errorf("delete voice sessions of channel: %w", err)
	}
	return nil
}

// OnServerDeleted corta todas las salas con sesiones registradas del servidor
// y luego elimina esas sesiones. Un error se devuelve para reintentar el evento.
func (s *Service) OnServerDeleted(ctx context.Context, serverID string) error {
	if !s.isVoiceEnabled() {
		return nil
	}

	sessions, err := s.sessions.ByServer(ctx, serverID)
	if err != nil {
		return fmt.Errorf("list voice sessions of server: %w", err)
	}
	rooms := make(map[string]struct{}, len(sessions))
	for _, session := range sessions {
		rooms[session.ChannelID] = struct{}{}
	}
	for roomName := range rooms {
		roomCtx, cancel := context.WithTimeout(ctx, s.apiTimeout)
		err := s.rooms.DeleteRoom(roomCtx, roomName)
		cancel()
		if err != nil {
			return fmt.Errorf("delete voice room %s: %w", roomName, err)
		}
	}
	for _, session := range sessions {
		if err := s.sessions.DeleteIfUnchanged(ctx, session); err != nil {
			return fmt.Errorf("delete voice session of %s: %w", session.UserID, err)
		}
	}
	return nil
}

// OnServerSuspended corta las sesiones de voz anteriores a la suspensión sin
// borrar las salas ni ningún dato persistente del servidor.
func (s *Service) OnServerSuspended(ctx context.Context, e ServerSuspended) error {
	if !s.isVoiceEnabled() {
		return nil
	}

	sessions, err := s.sessions.ByServer(ctx, e.ServerID)
	if err != nil {
		return fmt.Errorf("list voice sessions of suspended server: %w", err)
	}
	for _, session := range sessions {
		if !session.JoinedAt.Before(e.OccurredAt) {
			continue
		}
		roomCtx, cancel := context.WithTimeout(ctx, s.apiTimeout)
		err := s.rooms.Evict(roomCtx, Eviction{
			RoomName:     session.ChannelID,
			Identity:     session.UserID,
			Reason:       domain.VoiceDisconnectReasonSuspended,
			RevokeBefore: s.now().UTC(),
		})
		cancel()
		if err != nil {
			return fmt.Errorf("evict %s from suspended server voice room: %w", session.UserID, err)
		}
		if err := s.sessions.DeleteIfUnchanged(ctx, session); err != nil {
			return fmt.Errorf("delete voice session of %s: %w", session.UserID, err)
		}
	}
	return nil
}

// OnUserSuspended corta la llamada de la cuenta suspendida, si empezó antes
// del evento. Un error de LiveKit se devuelve, para que el evento se
// reintente.
func (s *Service) OnUserSuspended(ctx context.Context, e UserSuspended) error {
	return s.cutSession(ctx, e.UserID, e.OccurredAt, domain.VoiceDisconnectReasonSuspended, nil)
}

// OnPermissionsChanged corta, con permissions_revoked, la llamada de cada
// miembro de e al que le falta VIEW_CHANNEL o CONNECT en el servidor, si su
// sesión de voz es de e.ServerID y empezó antes del evento. Un error de
// LiveKit se devuelve, para que el evento se reintente entero.
func (s *Service) OnPermissionsChanged(ctx context.Context, e PermissionsChanged) error {
	sameServer := func(session domain.VoiceSession) bool {
		return session.ServerID == e.ServerID
	}
	for _, member := range e.Members {
		if domain.HasPermission(member.Permissions, joinPermissions) {
			continue
		}
		err := s.cutSession(ctx, member.UserID, e.OccurredAt, domain.VoiceDisconnectReasonPermissionsRevoked, sameServer)
		if err != nil {
			return fmt.Errorf("cut voice session of %s: %w", member.UserID, err)
		}
	}
	return nil
}

// OnMuteChanged vuelve a evaluar si el usuario puede publicar en la llamada en
// la que está, si está en una de e.ServerID (SCRUM-71). No mira si el evento era
// muted o unmuted: lee la proyección y aplica lo que dice (N7), así un evento
// atrasado o repetido no deja a nadie mudo ni liberado de más. Sin sesión, o con
// la sesión en otro servidor, no hace nada. Un error de LiveKit se devuelve,
// para que el evento se reintente.
func (s *Service) OnMuteChanged(ctx context.Context, e MuteChanged) error {
	if !s.isVoiceEnabled() {
		return nil
	}

	session, err := s.sessions.Get(ctx, e.UserID)
	if err != nil {
		return fmt.Errorf("get voice session: %w", err)
	}
	if session == nil || session.ServerID != e.ServerID {
		return nil
	}

	member, err := s.auth.MemberAccess(ctx, e.ServerID, e.UserID)
	if err != nil {
		return fmt.Errorf("read membership projection: %w", err)
	}
	return s.setPublishPermission(ctx, session.ChannelID, e.UserID, publishState(member, s.now().UTC()))
}

// cutSession saca a userID de su sala con reason y borra su sesión. Solo
// corta una sesión que empezó antes de occurredAt y que cumple matches (nil
// acepta cualquiera): así un evento atrasado no corta una unión nueva, y un
// evento repetido no encuentra nada que cortar.
func (s *Service) cutSession(
	ctx context.Context,
	userID string,
	occurredAt time.Time,
	reason domain.VoiceDisconnectReason,
	matches func(domain.VoiceSession) bool,
) error {
	if !s.isVoiceEnabled() {
		return nil
	}

	session, err := s.sessions.Get(ctx, userID)
	if err != nil {
		return fmt.Errorf("get voice session: %w", err)
	}
	if session == nil || !session.JoinedAt.Before(occurredAt) || (matches != nil && !matches(*session)) {
		return nil
	}

	roomCtx, cancel := context.WithTimeout(ctx, s.apiTimeout)
	defer cancel()
	err = s.rooms.Evict(roomCtx, Eviction{
		RoomName:     session.ChannelID,
		Identity:     userID,
		Reason:       reason,
		RevokeBefore: s.now().UTC(),
	})
	if err != nil {
		return fmt.Errorf("evict from voice room: %w", err)
	}
	if err := s.sessions.DeleteIfUnchanged(ctx, *session); err != nil {
		return fmt.Errorf("delete voice session: %w", err)
	}
	return nil
}
