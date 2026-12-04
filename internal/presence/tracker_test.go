package presence_test

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/presence"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

const (
	instanceID = "instance-1"
	userID     = "user-1"
	wait       = 2 * time.Second
	step       = 5 * time.Millisecond
)

// fakeStore guarda en memoria los latidos que dejaría el repositorio.
type fakeStore struct {
	mu      sync.Mutex
	beats   map[string]int // userID -> conexiones del último latido
	idle    map[string]bool
	touches int
	removes int
	err     error
}

func newFakeStore() *fakeStore {
	return &fakeStore{beats: make(map[string]int), idle: make(map[string]bool)}
}

func (s *fakeStore) Touch(_ context.Context, _ string, connections map[string]int, idle map[string]bool, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.touches++
	if s.err != nil {
		return s.err
	}
	maps.Copy(s.beats, connections)
	for user := range connections {
		s.idle[user] = idle[user]
	}
	return nil
}

func (s *fakeStore) Remove(_ context.Context, user, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removes++
	if s.err != nil {
		return s.err
	}
	delete(s.beats, user)
	return nil
}

func (s *fakeStore) beat(user string) (int, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	count, ok := s.beats[user]
	return count, ok
}

func (s *fakeStore) isIdle(user string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.idle[user]
}

func (s *fakeStore) calls() (touches, removes int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.touches, s.removes
}

// setup levanta un hub real con el tracker enganchado y un servidor que acepta
// conexiones de userID.
func setup(t *testing.T, store *fakeStore, opts ...presence.Option) (hub *realtime.Hub, dial func() *websocket.Conn, stop func()) {
	t.Helper()

	hub = realtime.NewHub()
	tracker := presence.NewTracker(instanceID, hub, store, slog.New(slog.DiscardHandler), opts...)
	hub.OnConnectionsChanged(tracker.ConnectionsChanged)

	hubCtx, stopHub := context.WithCancel(context.Background())
	t.Cleanup(stopHub)
	go hub.Run(hubCtx)

	trackerCtx, stopTracker := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		tracker.Run(trackerCtx)
	}()
	stop = func() {
		stopTracker()
		<-done
	}

	var serving sync.WaitGroup
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		serving.Add(1)
		go func() {
			defer serving.Done()
			realtime.NewConn(hub, ws, realtime.WithUserID(userID)).Serve()
		}()
	}))
	// Los cleanups corren al revés: primero se cierran los clientes (los
	// registra dial), después terminan sus Serve y recién ahí paran el tracker
	// y el hub.
	t.Cleanup(stop)
	t.Cleanup(serving.Wait)
	t.Cleanup(srv.Close)

	dial = func() *websocket.Conn {
		client, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
		if resp != nil {
			defer func() { _ = resp.Body.Close() }()
		}
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })
		return client
	}
	return hub, dial, stop
}

func beatsWith(store *fakeStore, connections int) func() bool {
	return func() bool {
		count, ok := store.beat(userID)
		return ok && count == connections
	}
}

func gone(store *fakeStore) func() bool {
	return func() bool {
		_, ok := store.beat(userID)
		return !ok
	}
}

func TestTracker_KeepsTheHeartbeatUntilTheLastConnectionCloses(t *testing.T) {
	store := newFakeStore()
	hub, dial, _ := setup(t, store)

	first := dial()
	require.Eventually(t, beatsWith(store, 1), wait, step, "la primera conexión no dejó latido")
	second := dial()
	require.Eventually(t, beatsWith(store, 2), wait, step)

	require.NoError(t, first.Close())
	require.Eventually(t, beatsWith(store, 1), wait, step)
	_, removes := store.calls()
	assert.Zero(t, removes, "cerrar una de dos conexiones no borra el latido")
	assert.Equal(t, map[string]int{userID: 1}, hub.ConnectionCounts())

	require.NoError(t, second.Close())
	require.Eventually(t, gone(store), wait, step, "cerrar la última conexión no borró el latido")
	assert.Zero(t, hub.UserConnections(userID))
}

func TestTracker_RenewsTheHeartbeatOfConnectedUsers(t *testing.T) {
	store := newFakeStore()
	_, dial, _ := setup(t, store, presence.WithInterval(10*time.Millisecond))

	dial()

	assert.Eventually(t, func() bool {
		touches, _ := store.calls()
		return touches >= 3
	}, wait, step)
}

func TestTracker_RemovesTheHeartbeatOnHubShutdown(t *testing.T) {
	store := newFakeStore()
	hub, dial, stop := setup(t, store)
	client := dial()
	require.Eventually(t, beatsWith(store, 1), wait, step)
	// El cliente tiene que leer para contestar el cierre que manda el hub.
	go func() {
		for {
			if _, _, err := client.ReadMessage(); err != nil {
				return
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	hub.Shutdown(ctx)
	stop()

	assert.True(t, gone(store)(), "el apagado ordenado dejó un latido")
}

func TestTracker_KeepsRunningWhenTheStoreFails(t *testing.T) {
	store := newFakeStore()
	store.err = errors.New("mongo caído")
	_, dial, _ := setup(t, store, presence.WithInterval(10*time.Millisecond))

	client := dial()
	require.Eventually(t, func() bool {
		touches, _ := store.calls()
		return touches >= 2
	}, wait, step)
	require.NoError(t, client.Close())

	assert.Eventually(t, func() bool {
		_, removes := store.calls()
		return removes == 1
	}, wait, step)
}
