package realtime_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

const testChannelID = "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a01"

// capturingHandler es un realtime.MessageSendHandler que anota cada
// llamada, para verificar qué le llega una vez que un frame pasó CA2/CA4.
type capturingHandler struct {
	mu    sync.Mutex
	calls []capturedCall
}

type capturedCall struct {
	userID        string
	frame         realtime.MessageSendFrame
	correlationID string
}

func (h *capturingHandler) HandleMessageSend(_ context.Context, _ realtime.Replier, userID string, frame realtime.MessageSendFrame, correlationID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calls = append(h.calls, capturedCall{userID: userID, frame: frame, correlationID: correlationID})
}

func (h *capturingHandler) snapshot() []capturedCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]capturedCall(nil), h.calls...)
}

func sendFrame(t *testing.T, client *websocket.Conn, frame realtime.MessageSendFrame) {
	t.Helper()
	payload, err := json.Marshal(frame)
	require.NoError(t, err)
	require.NoError(t, client.WriteMessage(websocket.TextMessage, payload))
}

func readErrorFrame(t *testing.T, client *websocket.Conn) realtime.ErrorFrame {
	t.Helper()
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := client.ReadMessage()
	require.NoError(t, err)

	var frame realtime.ErrorFrame
	require.NoError(t, json.Unmarshal(payload, &frame))
	return frame
}

func sampleSendFrame(content string) realtime.MessageSendFrame {
	return realtime.MessageSendFrame{
		Type:            realtime.FrameTypeMessageSend,
		ChannelID:       testChannelID,
		Content:         content,
		ClientMessageID: "c1c2c3c4-d1d2-4e3e-8f4f-a5a6b7b8c9c0",
	}
}

func TestConn_EmptyContent_RejectedWithEmptyMessage(t *testing.T) {
	handler := &capturingHandler{}
	_, url, conns := testHub(t, realtime.WithMessageSendHandler(handler))
	client := dial(t, url)
	<-conns

	sendFrame(t, client, sampleSendFrame("   "))

	frame := readErrorFrame(t, client)
	assert.Equal(t, realtime.FrameTypeError, frame.Type)
	assert.Equal(t, realtime.ErrorCodeEmptyMessage, frame.Error.Code)
	assert.NotEmpty(t, frame.Error.CorrelationID)
	assert.Nil(t, frame.Error.Details)
	assert.Empty(t, handler.snapshot(), "un mensaje vacío no debería llegar al handler")
}

func TestConn_ContentOverLimit_RejectedWithMessageTooLong(t *testing.T) {
	handler := &capturingHandler{}
	_, url, conns := testHub(t, realtime.WithMaxMessageLength(10), realtime.WithMessageSendHandler(handler))
	client := dial(t, url)
	<-conns

	sendFrame(t, client, sampleSendFrame(strings.Repeat("a", 11)))

	frame := readErrorFrame(t, client)
	assert.Equal(t, realtime.ErrorCodeMessageTooLong, frame.Error.Code)
	require.NotNil(t, frame.Error.Details)
	assert.Equal(t, 10, frame.Error.Details.MaxLength)
	assert.Empty(t, handler.snapshot())
}

func TestConn_ContentAtLimit_Accepted(t *testing.T) {
	handler := &capturingHandler{}
	_, url, conns := testHub(t,
		realtime.WithMaxMessageLength(10),
		realtime.WithUserID("user-1"),
		realtime.WithMessageSendHandler(handler),
	)
	client := dial(t, url)
	<-conns

	sendFrame(t, client, sampleSendFrame(strings.Repeat("a", 10)))

	require.Eventually(t, func() bool { return len(handler.snapshot()) == 1 }, time.Second, 10*time.Millisecond)
	call := handler.snapshot()[0]
	assert.Equal(t, "user-1", call.userID)
	assert.Equal(t, strings.Repeat("a", 10), call.frame.Content)
	assert.Equal(t, testChannelID, call.frame.ChannelID)
	assert.NotEmpty(t, call.correlationID)
}

func TestConn_ContentWithMultibyteRunes_CountsRunesNotBytes(t *testing.T) {
	handler := &capturingHandler{}
	// "á" ocupa 2 bytes en UTF-8 pero cuenta como 1 rune: 5 "á" son 5
	// caracteres visibles (10 bytes), y no deberían rechazarse con un
	// límite de 5.
	_, url, conns := testHub(t, realtime.WithMaxMessageLength(5), realtime.WithMessageSendHandler(handler))
	client := dial(t, url)
	<-conns

	sendFrame(t, client, sampleSendFrame(strings.Repeat("á", 5)))

	require.Eventually(t, func() bool { return len(handler.snapshot()) == 1 }, time.Second, 10*time.Millisecond)
}

func TestConn_UnknownFrameType_IsIgnored(t *testing.T) {
	handler := &capturingHandler{}
	_, url, conns := testHub(t, realtime.WithMessageSendHandler(handler))
	client := dial(t, url)
	<-conns

	require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(`{"type":"ping.custom"}`)))
	require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(`not json at all`)))

	// Ninguno de los dos frames de arriba tira nada abajo: un mensaje
	// válido después de esos dos se sigue procesando con normalidad.
	sendFrame(t, client, sampleSendFrame("hola"))

	require.Eventually(t, func() bool { return len(handler.snapshot()) == 1 }, time.Second, 10*time.Millisecond)
}

func TestConn_WithoutHandlerOption_UsesNoopAndConnectionStaysUsable(t *testing.T) {
	hub, url, conns := testHub(t)
	client := dial(t, url)
	conn := <-conns
	hub.Subscribe(testChannelID, conn)

	sendFrame(t, client, sampleSendFrame("hola"))

	// El noop no contesta nada por sí mismo; lo que importa es que la
	// conexión no se cae y sigue recibiendo broadcasts normalmente.
	hub.Broadcast(testChannelID, []byte("still-alive"))
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := client.ReadMessage()
	require.NoError(t, err)
	assert.Equal(t, "still-alive", string(payload))
}

// replyingHandler contesta cada frame con reply, para verificar qué frame
// le llega al emisor por el Replier de Conn.
type replyingHandler func(reply realtime.Replier, frame realtime.MessageSendFrame, correlationID string)

func (h replyingHandler) HandleMessageSend(_ context.Context, reply realtime.Replier, _ string, frame realtime.MessageSendFrame, correlationID string) {
	h(reply, frame, correlationID)
}

func TestConn_ReplierAck_SendsMessageAckFrameToSender(t *testing.T) {
	createdAt := time.Date(2026, 9, 20, 18, 30, 0, 123_000_000, time.UTC)
	handler := replyingHandler(func(reply realtime.Replier, frame realtime.MessageSendFrame, _ string) {
		reply.Ack(realtime.MessageAckFrame{
			ClientMessageID: frame.ClientMessageID,
			MessageID:       "d4c7b1a2-3e5f-4a6b-8c9d-0e1f2a3b4c5d",
			CreatedAt:       createdAt,
		})
	})
	_, url, conns := testHub(t, realtime.WithMessageSendHandler(handler))
	client := dial(t, url)
	<-conns

	sendFrame(t, client, sampleSendFrame("hola"))

	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := client.ReadMessage()
	require.NoError(t, err)

	var ack realtime.MessageAckFrame
	require.NoError(t, json.Unmarshal(payload, &ack))
	assert.Equal(t, realtime.FrameTypeMessageAck, ack.Type, "el Replier completa el type aunque el handler no lo pase")
	assert.Equal(t, "c1c2c3c4-d1d2-4e3e-8f4f-a5a6b7b8c9c0", ack.ClientMessageID)
	assert.Equal(t, "d4c7b1a2-3e5f-4a6b-8c9d-0e1f2a3b4c5d", ack.MessageID)
	assert.True(t, createdAt.Equal(ack.CreatedAt))
}

func TestConn_ReplierError_SendsErrorFrameWithCorrelationID(t *testing.T) {
	var gotCorrelationID string
	var mu sync.Mutex
	handler := replyingHandler(func(reply realtime.Replier, _ realtime.MessageSendFrame, correlationID string) {
		mu.Lock()
		gotCorrelationID = correlationID
		mu.Unlock()
		reply.Error(realtime.ErrorCodeInternal, correlationID)
	})
	_, url, conns := testHub(t, realtime.WithMessageSendHandler(handler))
	client := dial(t, url)
	<-conns

	sendFrame(t, client, sampleSendFrame("hola"))

	frame := readErrorFrame(t, client)
	assert.Equal(t, realtime.FrameTypeError, frame.Type)
	assert.Equal(t, realtime.ErrorCodeInternal, frame.Error.Code)
	assert.NotEmpty(t, frame.Error.Message)
	assert.Nil(t, frame.Error.Details)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, gotCorrelationID, frame.Error.CorrelationID)
}
