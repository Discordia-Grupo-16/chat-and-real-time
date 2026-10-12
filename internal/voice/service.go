package voice

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/access"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// errNotImplemented es provisorio, hasta que se implementen los métodos con
// los nombres de los parámetros que hoy van en blanco.
var errNotImplemented = errors.New("voice: not implemented")

// Service emite tokens de voz y corta llamadas por pérdida de acceso.
type Service struct {
	auth       access.Projection
	sessions   SessionStore
	signer     TokenSigner
	rooms      RoomAdmin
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
// Devuelve domain.ErrVoiceUnavailable, domain.ErrChannelNotFound,
// access.ErrForbidden, domain.ErrNotVoiceChannel o un error de
// infraestructura.
func (s *Service) IssueToken(ctx context.Context, userID, channelID, correlationID string) (domain.VoiceToken, error) {
	if !s.isVoiceEnabled() {
		return domain.VoiceToken{}, domain.ErrVoiceUnavailable
	}

	// TODO(SCRUM-61): pedir VIEW_CHANNEL y CONNECT en el canal cuando chat
	// tenga los permisos en la proyección.
	channel, err := access.AuthorizeChannel(ctx, s.auth, channelID, userID)
	if err != nil {
		return domain.VoiceToken{}, err
	}
	if channel.Type != domain.ChannelTypeVoice {
		return domain.VoiceToken{}, domain.ErrNotVoiceChannel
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

	token, err := s.signer.Sign(userID, channel.ID)
	if err != nil {
		return domain.VoiceToken{}, fmt.Errorf("sign voice token: %w", err)
	}
	return token, nil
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

// OnMemberLeft corta la llamada de quien dejó el servidor.
func (s *Service) OnMemberLeft(_ context.Context, _ MemberLeft) error {
	return errNotImplemented
}

// OnChannelDeleted corta a todos los participantes del canal borrado.
func (s *Service) OnChannelDeleted(_ context.Context, _ string) error {
	return errNotImplemented
}

// OnUserSuspended corta la llamada de la cuenta suspendida.
func (s *Service) OnUserSuspended(_ context.Context, _ UserSuspended) error {
	return errNotImplemented
}
