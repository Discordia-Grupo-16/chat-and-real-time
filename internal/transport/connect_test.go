package transport_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

// serversStub es un transport.ActiveServersReader con respuesta fija, que
// anota con qué userID lo consultaron.
type serversStub struct {
	mu         sync.Mutex
	servers    []string
	err        error
	asked      []string
	members    []string
	membersErr error
}

func (s *serversStub) MemberServers(context.Context, string) ([]string, error) {
	return s.members, s.membersErr
}

func (s *serversStub) ActiveServers(_ context.Context, userID string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.asked = append(s.asked, userID)
	return s.servers, s.err
}

func (s *serversStub) askedFor() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.asked...)
}

type subscriberRecorder struct{ servers, notices []string }

func (r *subscriberRecorder) Subscribe(serverID string) { r.servers = append(r.servers, serverID) }

func (r *subscriberRecorder) SubscribeNotices(serverID string) {
	r.notices = append(r.notices, serverID)
}

// Los avisos van a todos los servidores donde es miembro, y los mensajes solo
// a los que puede ver (ADR-0019).
func TestSubscriptionsOnConnect_SubscribesNoticesToEveryMemberServer(t *testing.T) {
	stub := &serversStub{servers: []string{"s1"}, members: []string{"s1", "s2"}}
	handler := transport.NewSubscriptionsOnConnect(stub, discardLogger())
	subs := &subscriberRecorder{}

	require.NoError(t, handler.HandleConnect(context.Background(), subs, testUserID))

	assert.Equal(t, []string{"s1"}, subs.servers)
	assert.Equal(t, []string{"s1", "s2"}, subs.notices)
}

func TestSubscriptionsOnConnect_MemberServersError_IsReturned(t *testing.T) {
	stub := &serversStub{servers: []string{"s1"}, membersErr: errors.New("mongo down")}
	handler := transport.NewSubscriptionsOnConnect(stub, discardLogger())

	err := handler.HandleConnect(context.Background(), &subscriberRecorder{}, testUserID)

	assert.Error(t, err)
}

func TestSubscriptionsOnConnect_SubscribesToEveryActiveServer(t *testing.T) {
	handler := transport.NewSubscriptionsOnConnect(&serversStub{servers: []string{"s1", "s2"}}, discardLogger())
	subs := &subscriberRecorder{}

	require.NoError(t, handler.HandleConnect(context.Background(), subs, testUserID))

	assert.Equal(t, []string{"s1", "s2"}, subs.servers)
}

// TestSubscriptionsOnConnect_NothingVisible_OpensWithoutSubscriptions fija
// dónde vive el filtro por VIEW_CHANNEL: en `ActiveServers`, no acá. El
// handler suscribe exactamente lo que le devuelven, y una lista vacía —alguien
// que no puede ver ningún servidor— abre la conexión igual.
//
// Cerrarla sería peor: el cliente reconectaría en loop, y el permiso puede
// volver en cualquier momento por el relevo.
func TestSubscriptionsOnConnect_NothingVisible_OpensWithoutSubscriptions(t *testing.T) {
	handler := transport.NewSubscriptionsOnConnect(&serversStub{servers: nil}, discardLogger())
	subs := &subscriberRecorder{}

	require.NoError(t, handler.HandleConnect(context.Background(), subs, testUserID))

	assert.Empty(t, subs.servers)
}

func TestSubscriptionsOnConnect_ProjectionError_IsReturned(t *testing.T) {
	handler := transport.NewSubscriptionsOnConnect(&serversStub{err: errors.New("mongo down")}, discardLogger())
	subs := &subscriberRecorder{}

	err := handler.HandleConnect(context.Background(), subs, testUserID)

	assert.Error(t, err)
	assert.Empty(t, subs.servers)
}

// dialAs abre un WebSocket contra srv como userID y devuelve el status del
// handshake (0 si ni siquiera hubo respuesta).
func dialAs(t *testing.T, srv *httptest.Server, userID string) (*websocket.Conn, int, error) {
	t.Helper()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, resp, err := websocket.DefaultDialer.Dial(url, http.Header{"X-User-Id": []string{userID}})
	if conn != nil {
		t.Cleanup(func() { _ = conn.Close() })
	}
	status := 0
	if resp != nil {
		status = resp.StatusCode
		_ = resp.Body.Close()
	}
	return conn, status, err
}

// connectDone envuelve un ConnectHandler y avisa cuando terminó: para
// entonces sus Subscribe ya los recibió el hub, y un Broadcast posterior
// los encuentra aplicados.
type connectDone struct {
	inner realtime.ConnectHandler
	done  chan struct{}
}

func (c connectDone) HandleConnect(ctx context.Context, subs realtime.Subscriber, userID string) error {
	defer close(c.done)
	return c.inner.HandleConnect(ctx, subs, userID)
}

func TestWebSocket_OnConnect_SubscribesTheUserToTheirServers(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())
	onConnect := connectDone{
		inner: transport.NewSubscriptionsOnConnect(&serversStub{servers: []string{testServerID}}, discardLogger()),
		done:  make(chan struct{}),
	}

	srv := httptest.NewServer(transport.WebSocket(hub, onConnect, nil, discardLogger(), testMaxMessageLength, ""))
	t.Cleanup(srv.Close)

	conn, _, err := dialAs(t, srv, testUserID)
	require.NoError(t, err)
	select {
	case <-onConnect.done:
	case <-time.After(2 * time.Second):
		t.Fatal("el ConnectHandler no corrió")
	}

	hub.Broadcast(testServerID, []byte("hola"))

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := conn.ReadMessage()
	require.NoError(t, err)
	assert.Equal(t, "hola", string(payload))
}

func TestWebSocket_UppercaseUserID_IsCanonicalized(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())
	servers := &serversStub{}

	srv := httptest.NewServer(transport.WebSocket(hub, transport.NewSubscriptionsOnConnect(servers, discardLogger()), nil, discardLogger(), testMaxMessageLength, ""))
	t.Cleanup(srv.Close)

	_, _, err := dialAs(t, srv, strings.ToUpper(testUserID))
	require.NoError(t, err)

	require.Eventually(t, func() bool { return len(servers.askedFor()) == 1 }, 2*time.Second, 10*time.Millisecond)
	assert.Equal(t, []string{testUserID}, servers.askedFor(), "la proyección guarda el UUID en minúsculas")
	assert.True(t, hub.HasUser(testUserID), "y el hub indexa con la misma forma que usa el relevo")
}

func TestWebSocket_InvalidUserID_RejectsWithUnauthorized(t *testing.T) {
	hub := realtime.NewHub()
	go hub.Run(context.Background())

	srv := httptest.NewServer(transport.WebSocket(hub, nil, nil, discardLogger(), testMaxMessageLength, ""))
	t.Cleanup(srv.Close)

	_, status, err := dialAs(t, srv, "no-es-un-uuid")

	require.Error(t, err)
	assert.Equal(t, http.StatusUnauthorized, status)
}
