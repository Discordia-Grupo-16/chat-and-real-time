// Package presence mantiene el estado de actividad de los usuarios (SCRUM-27).
package presence

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"
)

// HeartbeatInterval es cada cuánto una instancia renueva el latido de los
// usuarios que tiene conectados.
const HeartbeatInterval = 15 * time.Second

// storeTimeout acota cada escritura, para que un Mongo lento no frene el loop.
const storeTimeout = 5 * time.Second

// Registry dice quién está conectado a esta instancia. Lo implementa
// *realtime.Hub.
type Registry interface {
	ConnectionCounts() map[string]int
	UserConnections(userID string) int
	// IdleUsers devuelve los usuarios cuyas conexiones en esta instancia
	// avisaron todas inactividad.
	IdleUsers() map[string]bool
}

// Store guarda los latidos. Lo implementa *repository.PresenceStore.
type Store interface {
	// Touch renueva el latido de connections (conexiones por usuario). Los que
	// estén en idle quedan como inactivos en esta instancia.
	Touch(ctx context.Context, instanceID string, connections map[string]int, idle map[string]bool, at time.Time) error
	Remove(ctx context.Context, userID, instanceID string) error
}

// SweepInterval es cada cuánto una instancia busca a los usuarios que
// quedaron sin latido vigente.
const SweepInterval = 30 * time.Second

// Statuses recalcula el estado derivado. Lo implementa *Service.
type Statuses interface {
	Refresh(ctx context.Context, userIDs []string)
	Sweep(ctx context.Context)
}

// Tracker lleva al Store el latido de los usuarios de esta instancia.
//
// Todas las escrituras salen de la goroutine de Run, y ante un cambio no usa
// lo que pasó sino lo que el Registry dice en ese momento. Así una reconexión
// rápida (cierra y abre casi a la vez) no puede terminar con el borrado
// aplicado después del alta.
type Tracker struct {
	instanceID string
	registry   Registry
	store      Store
	logger     *slog.Logger
	interval   time.Duration

	statuses      Statuses
	sweepInterval time.Duration

	mu      sync.Mutex
	pending map[string]struct{}
	wake    chan struct{}
}

// Option ajusta un Tracker al construirlo.
type Option func(*Tracker)

// WithInterval cambia el período del latido. Lo usan los tests.
func WithInterval(d time.Duration) Option {
	return func(t *Tracker) { t.interval = d }
}

// WithStatuses hace que el tracker recalcule el estado derivado después de
// cada escritura y barra a los desconectados.
func WithStatuses(s Statuses) Option {
	return func(t *Tracker) { t.statuses = s }
}

// WithSweepInterval cambia el período del barrido. Lo usan los tests.
func WithSweepInterval(d time.Duration) Option {
	return func(t *Tracker) { t.sweepInterval = d }
}

// NewTracker arma el tracker de la instancia instanceID. Hay que correr Run en
// su propia goroutine.
func NewTracker(instanceID string, registry Registry, store Store, logger *slog.Logger, opts ...Option) *Tracker {
	t := &Tracker{
		instanceID: instanceID,
		registry:   registry,
		store:      store,
		logger:     logger,
		interval:   HeartbeatInterval,
		pending:    make(map[string]struct{}),
		wake:       make(chan struct{}, 1),

		sweepInterval: SweepInterval,
	}
	for _, opt := range opts {
		opt(t)
	}
	return t
}

// ConnectionsChanged anota que cambiaron las conexiones de userID. No bloquea:
// varios cambios del mismo usuario antes de que Run los atienda cuentan como
// uno.
func (t *Tracker) ConnectionsChanged(userID string) {
	t.mu.Lock()
	t.pending[userID] = struct{}{}
	t.mu.Unlock()

	select {
	case t.wake <- struct{}{}:
	default:
	}
}

// Run atiende los cambios y late cada intervalo hasta que ctx se cancela.
// Antes de volver atiende los cambios pendientes, así el apagado ordenado
// borra los latidos de las conexiones que cerró.
func (t *Tracker) Run(ctx context.Context) {
	ticker := time.NewTicker(t.interval)
	defer ticker.Stop()
	sweeper := time.NewTicker(t.sweepInterval)
	defer sweeper.Stop()

	// Las escrituras no se cortan con ctx: cada una tiene su propio timeout.
	writeCtx := context.WithoutCancel(ctx)
	for {
		select {
		case <-ctx.Done():
			// Sin recalcular: al apagarse, el bus ya está cerrado. El barrido
			// de otra instancia se ocupa de quien no se reconecte.
			t.flush(writeCtx)
			return
		case <-t.wake:
			t.refresh(writeCtx, t.flush(writeCtx))
		case <-ticker.C:
			connected := t.registry.ConnectionCounts()
			if t.touch(writeCtx, connected) {
				t.refresh(writeCtx, slices.Collect(maps.Keys(connected)))
			}
		case <-sweeper.C:
			t.sweep(writeCtx)
		}
	}
}

// flush aplica los cambios pendientes: late por quien sigue conectado y borra
// el latido de quien ya no tiene ninguna conexión en esta instancia. Devuelve
// los usuarios cuyo latido quedó escrito, para recalcular su estado.
func (t *Tracker) flush(ctx context.Context) []string {
	t.mu.Lock()
	changed := t.pending
	t.pending = make(map[string]struct{})
	t.mu.Unlock()

	connected := make(map[string]int, len(changed))
	var written []string
	for userID := range changed {
		if count := t.registry.UserConnections(userID); count > 0 {
			connected[userID] = count
			continue
		}
		if t.remove(ctx, userID) {
			written = append(written, userID)
		}
	}
	if t.touch(ctx, connected) {
		written = slices.AppendSeq(written, maps.Keys(connected))
	}
	return written
}

func (t *Tracker) refresh(ctx context.Context, userIDs []string) {
	if t.statuses == nil || len(userIDs) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	t.statuses.Refresh(ctx, userIDs)
}

func (t *Tracker) sweep(ctx context.Context) {
	if t.statuses == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	t.statuses.Sweep(ctx)
}

// touch no reintenta: el próximo latido vuelve a escribir.
func (t *Tracker) touch(ctx context.Context, connections map[string]int) bool {
	if len(connections) == 0 {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	if err := t.store.Touch(ctx, t.instanceID, connections, t.registry.IdleUsers(), time.Now()); err != nil {
		t.logger.Error("presence heartbeat failed", "instanceId", t.instanceID, "error", err)
		return false
	}
	return true
}

// remove no reintenta: un latido que quedó deja de contar solo al envejecer.
func (t *Tracker) remove(ctx context.Context, userID string) bool {
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	if err := t.store.Remove(ctx, userID, t.instanceID); err != nil {
		t.logger.Error("presence removal failed", "instanceId", t.instanceID, "userId", userID, "error", err)
		return false
	}
	return true
}
