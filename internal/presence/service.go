package presence

import (
	"context"
	"log/slog"
	"time"
)

// StatusStore guarda el estado derivado. Lo implementa
// *repository.PresenceStore.
type StatusStore interface {
	// ActiveInstances devuelve, por usuario, las instancias con un latido
	// posterior a since. Un usuario sin ninguna no aparece.
	ActiveInstances(ctx context.Context, userIDs []string, since time.Time) (map[string][]Instance, error)
	// States devuelve lo guardado de cada usuario. Sin nada, no aparece.
	States(ctx context.Context, userIDs []string) (map[string]State, error)
	// SetStatus guarda status solo si es distinto del actual (compare-and-set)
	// y dice si cambió algo.
	SetStatus(ctx context.Context, userID string, status Status, at time.Time) (bool, error)
	// SetManual fija el estado manual. Si no había nada guardado del usuario,
	// lo crea como desconectado en at.
	SetManual(ctx context.Context, userID string, manual Manual, at time.Time) error
	// Forget vacía el estado guardado en at, para que se vuelva a publicar.
	Forget(ctx context.Context, userID string, at time.Time) error
	// Visible devuelve los usuarios que no figuran como desconectados.
	Visible(ctx context.Context) ([]string, error)
}

// Publisher publica chat.presence.changed. Lo implementa *bus.Publisher.
type Publisher interface {
	PublishPresenceChanged(ctx context.Context, userID string, status Status, updatedAt time.Time) error
}

// Service mantiene el estado derivado y publica cada cambio.
type Service struct {
	store     StatusStore
	publisher Publisher
	logger    *slog.Logger
}

// NewService arma el servicio. El publisher se le da con SetPublisher.
func NewService(store StatusStore, logger *slog.Logger) *Service {
	return &Service{store: store, logger: logger}
}

// SetPublisher fija a dónde se publican los cambios. Va aparte porque el bus
// necesita al hub andando; hay que llamarlo antes del primer Refresh.
func (s *Service) SetPublisher(p Publisher) {
	s.publisher = p
}

// Refresh recalcula el estado de userIDs y publica los que cambiaron. No
// devuelve error: lo que falle lo reintenta el próximo latido o barrido.
func (s *Service) Refresh(ctx context.Context, userIDs []string) {
	if len(userIDs) == 0 {
		return
	}
	// Primero lo guardado y después los latidos: así una conexión que entra
	// en el medio se ve en los latidos.
	states, err := s.store.States(ctx, userIDs)
	if err != nil {
		s.logger.Error("presence state read failed", "error", err)
		return
	}
	active, err := s.store.ActiveInstances(ctx, userIDs, time.Now().Add(-ActiveWindow))
	if err != nil {
		s.logger.Error("presence instances read failed", "error", err)
		return
	}
	for _, userID := range userIDs {
		state, known := states[userID]
		status := Derive(state.Manual, active[userID])
		// Un usuario del que no hay nada guardado ya está desconectado.
		if state.Status == status || (!known && status == StatusOffline) {
			continue
		}
		s.change(ctx, userID, status)
	}
}

// SetManual guarda el estado que el usuario fijó a mano (ManualNone vuelve al
// automático) y publica el estado derivado si cambió. El error es solo el de
// guardar: una vez guardado, el recálculo no se corta con la cancelación del
// pedido y, si falla, lo reintenta el próximo latido.
func (s *Service) SetManual(ctx context.Context, userID string, manual Manual) error {
	if err := s.store.SetManual(ctx, userID, manual, now()); err != nil {
		return err
	}
	refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
	defer cancel()
	s.Refresh(refreshCtx, []string{userID})
	return nil
}

// Sweep recalcula a todos los que figuran conectados: es lo que pasa a
// desconectado a quien quedó sin latido porque su instancia se cayó. Todas las
// instancias lo corren a la vez; el compare-and-set deja publicar a una sola.
func (s *Service) Sweep(ctx context.Context) {
	userIDs, err := s.store.Visible(ctx)
	if err != nil {
		s.logger.Error("presence sweep failed", "error", err)
		return
	}
	s.Refresh(ctx, userIDs)
}

func (s *Service) change(ctx context.Context, userID string, status Status) {
	at := now()
	changed, err := s.store.SetStatus(ctx, userID, status, at)
	if err != nil {
		s.logger.Error("presence state write failed", "userId", userID, "error", err)
		return
	}
	if !changed {
		return
	}
	if err := s.publisher.PublishPresenceChanged(ctx, userID, status, at); err != nil {
		s.logger.Error("presence publish failed", "userId", userID, "error", err)
		if err := s.store.Forget(ctx, userID, at); err != nil {
			s.logger.Error("presence state reset failed", "userId", userID, "error", err)
		}
	}
}

// now es el instante con la precisión que guarda Mongo (milisegundos): el
// evento tiene que llevar el mismo que quedó guardado.
func now() time.Time {
	return time.Now().UTC().Truncate(time.Millisecond)
}
