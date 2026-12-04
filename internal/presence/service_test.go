package presence_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/presence"
)

func TestDerive(t *testing.T) {
	active := presence.Instance{ID: "a"}
	idle := presence.Instance{ID: "b", Idle: true}

	cases := []struct {
		name      string
		manual    presence.Manual
		instances []presence.Instance
		want      presence.Status
	}{
		{"conectado", presence.ManualNone, []presence.Instance{active}, presence.StatusOnline},
		{"ausente en todas", presence.ManualNone, []presence.Instance{idle}, presence.StatusIdle},
		{"activo en una de dos", presence.ManualNone, []presence.Instance{idle, active}, presence.StatusOnline},
		{"sin latido", presence.ManualNone, nil, presence.StatusOffline},
		{"no molestar", presence.ManualDND, []presence.Instance{active}, presence.StatusDND},
		{"no molestar no pasa a ausente", presence.ManualDND, []presence.Instance{idle}, presence.StatusDND},
		{"no molestar sin latido", presence.ManualDND, nil, presence.StatusOffline},
		{"invisible", presence.ManualInvisible, []presence.Instance{active}, presence.StatusOffline},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, presence.Derive(tc.manual, tc.instances))
		})
	}
}

// memStatuses es un presence.StatusStore en memoria. Los latidos los lee de
// beats, el mismo store al que escribe el tracker.
type memStatuses struct {
	beats *fakeStore

	mu     sync.Mutex
	states map[string]presence.State
	err    error
}

func newMemStatuses(beats *fakeStore) *memStatuses {
	return &memStatuses{beats: beats, states: make(map[string]presence.State)}
}

func (m *memStatuses) ActiveInstances(_ context.Context, userIDs []string, _ time.Time) (map[string][]presence.Instance, error) {
	active := make(map[string][]presence.Instance)
	for _, id := range userIDs {
		if _, ok := m.beats.beat(id); ok {
			active[id] = []presence.Instance{{ID: instanceID, Idle: m.beats.isIdle(id)}}
		}
	}
	return active, nil
}

func (m *memStatuses) States(_ context.Context, userIDs []string) (map[string]presence.State, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	states := make(map[string]presence.State)
	for _, id := range userIDs {
		if state, ok := m.states[id]; ok {
			states[id] = state
		}
	}
	return states, m.err
}

func (m *memStatuses) SetStatus(_ context.Context, id string, status presence.Status, at time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	state, ok := m.states[id]
	if (ok && state.Status == status) || (!ok && status == presence.StatusOffline) {
		return false, nil
	}
	state.Status, state.UpdatedAt = status, at
	m.states[id] = state
	return true, nil
}

func (m *memStatuses) SetManual(_ context.Context, id string, manual presence.Manual, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return m.err
	}
	state, ok := m.states[id]
	if !ok {
		state = presence.State{Status: presence.StatusOffline, UpdatedAt: at}
	}
	state.Manual = manual
	m.states[id] = state
	return nil
}

func (m *memStatuses) Forget(_ context.Context, id string, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if state := m.states[id]; state.UpdatedAt.Equal(at) {
		state.Status = ""
		m.states[id] = state
	}
	return nil
}

func (m *memStatuses) Visible(context.Context) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var ids []string
	for id, state := range m.states {
		if state.Status != presence.StatusOffline {
			ids = append(ids, id)
		}
	}
	return ids, m.err
}

// published anota los eventos de presencia.
type published struct {
	mu       sync.Mutex
	statuses []presence.Status
	err      error
}

func (p *published) PublishPresenceChanged(_ context.Context, _ string, status presence.Status, _ time.Time) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	p.statuses = append(p.statuses, status)
	return nil
}

func (p *published) all() []presence.Status {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.statuses)
}

func newService(store presence.StatusStore, out presence.Publisher) *presence.Service {
	service := presence.NewService(store, slog.New(slog.DiscardHandler))
	service.SetPublisher(out)
	return service
}

func TestService_PublishesOnlyWhenTheStatusChanges(t *testing.T) {
	beats := newFakeStore()
	out := &published{}
	service := newService(newMemStatuses(beats), out)
	ctx := context.Background()

	service.Refresh(ctx, []string{userID})
	assert.Empty(t, out.all(), "alguien que nunca se conectó no cambia")

	require.NoError(t, beats.Touch(ctx, instanceID, map[string]int{userID: 1}, nil, time.Now()))
	service.Refresh(ctx, []string{userID})
	service.Refresh(ctx, []string{userID})
	require.NoError(t, beats.Remove(ctx, userID, instanceID))
	service.Refresh(ctx, []string{userID})

	assert.Equal(t, []presence.Status{presence.StatusOnline, presence.StatusOffline}, out.all())
}

func TestService_TwoSimultaneousSweepsPublishOnce(t *testing.T) {
	store := newMemStatuses(newFakeStore())
	ctx := context.Background()
	// Quedó "en línea" y sin latido: su instancia se cayó.
	_, err := store.SetStatus(ctx, userID, presence.StatusOnline, time.Now())
	require.NoError(t, err)
	out := &published{}

	var wg sync.WaitGroup
	for range 2 {
		service := newService(store, out)
		wg.Go(func() { service.Sweep(ctx) })
	}
	wg.Wait()

	assert.Equal(t, []presence.Status{presence.StatusOffline}, out.all())
}

func TestService_RetriesAChangeThatCouldNotBePublished(t *testing.T) {
	beats := newFakeStore()
	out := &published{err: errors.New("broker caído")}
	service := newService(newMemStatuses(beats), out)
	ctx := context.Background()
	require.NoError(t, beats.Touch(ctx, instanceID, map[string]int{userID: 1}, nil, time.Now()))

	service.Refresh(ctx, []string{userID})
	out.err = nil
	service.Sweep(ctx)

	assert.Equal(t, []presence.Status{presence.StatusOnline}, out.all())
}

func TestService_PublishesNothingWhenTheStoreFails(t *testing.T) {
	store := newMemStatuses(newFakeStore())
	store.err = errors.New("mongo caído")
	out := &published{}
	service := newService(store, out)

	service.Refresh(context.Background(), []string{userID})
	service.Sweep(context.Background())

	assert.Empty(t, out.all())
}

func TestTracker_ConnectingTwicePublishesASingleOnline(t *testing.T) {
	beats := newFakeStore()
	out := &published{}
	service := newService(newMemStatuses(beats), out)
	_, dial, _ := setup(t, beats, presence.WithStatuses(service), presence.WithInterval(10*time.Millisecond))

	first := dial()
	require.Eventually(t, beatsWith(beats, 1), wait, step)
	second := dial()
	require.Eventually(t, beatsWith(beats, 2), wait, step)
	assert.Equal(t, []presence.Status{presence.StatusOnline}, out.all())

	require.NoError(t, first.Close())
	require.NoError(t, second.Close())

	assert.Eventually(t, func() bool {
		return slices.Equal(out.all(), []presence.Status{presence.StatusOnline, presence.StatusOffline})
	}, wait, step, "cerrar la última conexión no publicó el desconectado")
}

func TestTracker_SweepsPeriodically(t *testing.T) {
	beats := newFakeStore()
	store := newMemStatuses(beats)
	_, err := store.SetStatus(context.Background(), "gone", presence.StatusOnline, time.Now())
	require.NoError(t, err)
	out := &published{}

	setup(t, beats, presence.WithStatuses(newService(store, out)), presence.WithSweepInterval(10*time.Millisecond))

	assert.Eventually(t, func() bool {
		return slices.Equal(out.all(), []presence.Status{presence.StatusOffline})
	}, wait, step)
}

func TestService_DoNotDisturbIsNotOverwrittenByConnectingOrIdling(t *testing.T) {
	beats := newFakeStore()
	out := &published{}
	service := newService(newMemStatuses(beats), out)

	require.NoError(t, service.SetManual(context.Background(), userID, presence.ManualDND))
	assert.Empty(t, out.all(), "sin conexiones sigue desconectado")

	_, dial, _ := setup(t, beats, presence.WithStatuses(service))
	client := dial()
	require.Eventually(t, func() bool { return len(out.all()) > 0 }, wait, step)
	require.NoError(t, client.WriteJSON(map[string]any{"type": "presence.activity", "idle": true}))
	require.Eventually(t, func() bool { return beats.isIdle(userID) }, wait, step)

	assert.Never(t, func() bool { return len(out.all()) > 1 }, 100*time.Millisecond, step)
	assert.Equal(t, []presence.Status{presence.StatusDND}, out.all())
}

func TestService_InvisibleIsPublishedAsOfflineAndNullReturnsToAutomatic(t *testing.T) {
	beats := newFakeStore()
	out := &published{}
	service := newService(newMemStatuses(beats), out)
	ctx := context.Background()
	require.NoError(t, beats.Touch(ctx, instanceID, map[string]int{userID: 1}, nil, time.Now()))
	service.Refresh(ctx, []string{userID})

	require.NoError(t, service.SetManual(ctx, userID, presence.ManualInvisible))
	require.NoError(t, service.SetManual(ctx, userID, presence.ManualInvisible))
	require.NoError(t, service.SetManual(ctx, userID, presence.ManualNone))

	assert.Equal(t, []presence.Status{presence.StatusOnline, presence.StatusOffline, presence.StatusOnline}, out.all())
}

func TestService_SetManualReportsAStoreFailure(t *testing.T) {
	store := newMemStatuses(newFakeStore())
	store.err = errors.New("mongo caído")

	assert.Error(t, newService(store, &published{}).SetManual(context.Background(), userID, presence.ManualDND))
}

func TestTracker_ActivityFramesPublishIdleAndOnline(t *testing.T) {
	beats := newFakeStore()
	out := &published{}
	service := newService(newMemStatuses(beats), out)
	_, dial, _ := setup(t, beats, presence.WithStatuses(service))
	client := dial()
	publishedAre := func(want ...presence.Status) func() bool {
		return func() bool { return slices.Equal(out.all(), want) }
	}
	require.Eventually(t, publishedAre(presence.StatusOnline), wait, step)

	// Sin `idle` o con otro tipo de dato, el frame se ignora.
	require.NoError(t, client.WriteJSON(map[string]any{"type": "presence.activity"}))
	require.NoError(t, client.WriteJSON(map[string]any{"type": "presence.activity", "idle": "yes"}))
	require.NoError(t, client.WriteJSON(map[string]any{"type": "presence.activity", "idle": true}))
	require.Eventually(t, publishedAre(presence.StatusOnline, presence.StatusIdle), wait, step)

	require.NoError(t, client.WriteJSON(map[string]any{"type": "presence.activity", "idle": false}))
	assert.Eventually(t, publishedAre(presence.StatusOnline, presence.StatusIdle, presence.StatusOnline), wait, step)
}

func TestTracker_OneActiveConnectionKeepsTheUserOnline(t *testing.T) {
	beats := newFakeStore()
	out := &published{}
	service := newService(newMemStatuses(beats), out)
	hub, dial, _ := setup(t, beats, presence.WithStatuses(service))
	first := dial()
	dial()
	require.Eventually(t, beatsWith(beats, 2), wait, step)

	require.NoError(t, first.WriteJSON(map[string]any{"type": "presence.activity", "idle": true}))

	assert.Never(t, func() bool { return len(hub.IdleUsers()) > 0 }, 200*time.Millisecond, step)
	assert.Equal(t, []presence.Status{presence.StatusOnline}, out.all())
}
