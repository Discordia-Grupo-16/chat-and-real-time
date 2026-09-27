package realtime_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// connectStub es un realtime.ConnectHandler que suscribe a servers (o
// falla con err) y avisa por done cuando terminó.
type connectStub struct {
	servers []string
	err     error
	userID  chan string
	done    chan struct{}
}

func newConnectStub(servers []string, err error) *connectStub {
	return &connectStub{servers: servers, err: err, userID: make(chan string, 1), done: make(chan struct{})}
}

func (s *connectStub) HandleConnect(_ context.Context, subs realtime.Subscriber, userID string) error {
	defer close(s.done)
	s.userID <- userID
	if s.err != nil {
		return s.err
	}
	for _, serverID := range s.servers {
		subs.Subscribe(serverID)
	}
	return nil
}

func TestConn_ConnectHandler_SubscriptionsReceiveBroadcasts(t *testing.T) {
	stub := newConnectStub([]string{"server-1", "server-2"}, nil)
	hub, url, conns := testHub(t, realtime.WithUserID("user-1"), realtime.WithConnectHandler(stub))
	client := dial(t, url)
	<-conns
	<-stub.done

	assert.Equal(t, "user-1", <-stub.userID)
	hub.Broadcast("server-2", []byte("hola"))

	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := client.ReadMessage()
	require.NoError(t, err)
	assert.Equal(t, "hola", string(payload))
}

func TestConn_ConnectHandlerError_ClosesWith1011(t *testing.T) {
	stub := newConnectStub(nil, errors.New("mongo down"))
	_, url, conns := testHub(t, realtime.WithUserID("user-1"), realtime.WithConnectHandler(stub))
	client := dial(t, url)
	<-conns

	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err := client.ReadMessage()

	var closeErr *websocket.CloseError
	require.ErrorAs(t, err, &closeErr)
	assert.Equal(t, websocket.CloseInternalServerErr, closeErr.Code,
		"sin sus suscripciones la conexión no sirve: se cierra para que el cliente reconecte")
}
