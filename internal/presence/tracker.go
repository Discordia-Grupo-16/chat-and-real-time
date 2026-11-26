// Package presence mantiene el estado de actividad de los usuarios (SCRUM-27).
package presence

import (
	"context"
	"log/slog"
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
}

// Store guarda los latidos. Lo implementa *repository.PresenceStore.
type Store interface {
	Touch(ctx context.Context, instanceID string, connections map[string]int, at time.Time) error
	Remove(ctx context.Context, userID, instanceID string) error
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

	// Las escrituras no se cortan con ctx: cada una tiene su propio timeout.
	writeCtx := context.WithoutCancel(ctx)
	for {
		select {
		case <-ctx.Done():
			t.flush(writeCtx)
			return
		case <-t.wake:
			t.flush(writeCtx)
		case <-ticker.C:
			t.touch(writeCtx, t.registry.ConnectionCounts())
		}
	}
}

// flush aplica los cambios pendientes: late por quien sigue conectado y borra
// el latido de quien ya no tiene ninguna conexión en esta instancia.
func (t *Tracker) flush(ctx context.Context) {
	t.mu.Lock()
	changed := t.pending
	t.pending = make(map[string]struct{})
	t.mu.Unlock()

	connected := make(map[string]int, len(changed))
	for userID := range changed {
		if count := t.registry.UserConnections(userID); count > 0 {
			connected[userID] = count
			continue
		}
		t.remove(ctx, userID)
	}
	t.touch(ctx, connected)
}

// touch no reintenta: el próximo latido vuelve a escribir.
func (t *Tracker) touch(ctx context.Context, connections map[string]int) {
	if len(connections) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	if err := t.store.Touch(ctx, t.instanceID, connections, time.Now()); err != nil {
		t.logger.Error("presence heartbeat failed", "instanceId", t.instanceID, "error", err)
	}
}

// remove no reintenta: un latido que quedó deja de contar solo al envejecer.
func (t *Tracker) remove(ctx context.Context, userID string) {
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	if err := t.store.Remove(ctx, userID, t.instanceID); err != nil {
		t.logger.Error("presence removal failed", "instanceId", t.instanceID, "userId", userID, "error", err)
	}
}
