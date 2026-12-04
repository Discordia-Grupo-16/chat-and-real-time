package transport_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

const (
	testUserID          = "a3d5f8e2-9b0c-4f4e-b1a7-5d2c8e6f3b44"
	testChannelID       = "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a01"
	testServerID        = "0b9a3f57-2a71-4c1e-8f2a-7c1d4b2e9c10"
	testClientMessageID = "c1c2c3c4-d1d2-4e3e-8f4f-a5a6b7b8c9c0"
	testCorrelationID   = "f2d1c6a4-5b8e-4f7a-9c3d-1e0a2b4c6d8e"
)

func sendFrame(content string) realtime.MessageSendFrame {
	return realtime.MessageSendFrame{
		Type:            realtime.FrameTypeMessageSend,
		ChannelID:       testChannelID,
		Content:         content,
		ClientMessageID: testClientMessageID,
	}
}

// memAuth es una transport.Authorization en memoria. channelErr y
// memberErr simulan una falla leyendo la proyección.
type memAuth struct {
	channels    map[string]domain.Channel
	members     map[string]bool
	permissions map[string]int64
	channelErr  error
	memberErr   error
	permsErr    error
	suspended   bool
	suspendErr  error
	// mutedUntil es el silencio de moderación de testUserID (SCRUM-71).
	mutedUntil *time.Time
}

// memberOfTestChannel es la proyección del caso feliz: testChannelID
// pertenece a testServerID y testUserID es miembro activo.
func memberOfTestChannel() *memAuth {
	return &memAuth{
		channels: map[string]domain.Channel{
			testChannelID: {ID: testChannelID, ServerID: testServerID, Name: "general", Type: "text"},
		},
		members: map[string]bool{testServerID + ":" + testUserID: true},
		// Con SEND_MESSAGES: el caso feliz de los tests que ya existían, que
		// se escribieron cuando ser miembro era todo lo que hacía falta.
		permissions: map[string]int64{
			testServerID + ":" + testUserID: domain.PermissionViewChannel | domain.PermissionSendMessages,
		},
	}
}

func (a *memAuth) MemberAccess(
	_ context.Context, serverID, userID string,
) (domain.MemberAccess, error) {
	// Un solo error: la membresía y el bitmask salen del mismo documento, así
	// que una lectura que falla no da la mitad.
	if a.memberErr != nil {
		return domain.MemberAccess{}, a.memberErr
	}
	if a.permsErr != nil {
		return domain.MemberAccess{}, a.permsErr
	}
	key := serverID + ":" + userID
	return domain.MemberAccess{
		Active:      a.members[key],
		Permissions: a.permissions[key],
		MutedUntil:  a.mutedUntil,
	}, nil
}

func (a *memAuth) Channel(_ context.Context, channelID string) (domain.Channel, error) {
	if a.channelErr != nil {
		return domain.Channel{}, a.channelErr
	}
	ch, ok := a.channels[channelID]
	if !ok {
		return domain.Channel{}, domain.ErrChannelNotFound
	}
	return ch, nil
}

func (a *memAuth) IsServerSuspended(context.Context, string) (bool, error) {
	return a.suspended, a.suspendErr
}

// memStore es un transport.MessageStore en memoria con la misma semántica
// que el de Mongo: un {channelId, clientMessageId} repetido devuelve el
// original con created=false.
type memStore struct {
	mu   sync.Mutex
	byID map[string]domain.Message
	err  error
}

func newMemStore() *memStore {
	return &memStore{byID: make(map[string]domain.Message)}
}

func (s *memStore) Create(_ context.Context, msg domain.Message) (domain.Message, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return domain.Message{}, false, s.err
	}
	key := msg.ChannelID + "|" + msg.ClientMessageID
	if existing, ok := s.byID[key]; ok {
		return existing, false, nil
	}
	s.byID[key] = msg
	return msg, true, nil
}

func (s *memStore) all() []domain.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.Message
	for _, m := range s.byID {
		out = append(out, m)
	}
	return out
}

// recordingReplier anota lo que el handler le contesta al emisor. steps
// es compartido con orderedPublisher para verificar el orden ack → publish.
type recordingReplier struct {
	acks   []realtime.MessageAckFrame
	errors []string
	steps  *[]string
}

func (r *recordingReplier) Ack(ack realtime.MessageAckFrame) {
	r.acks = append(r.acks, ack)
	if r.steps != nil {
		*r.steps = append(*r.steps, "ack")
	}
}

func (r *recordingReplier) Error(code, correlationID string) {
	r.errors = append(r.errors, code+"|"+correlationID)
}

// orderedPublisher es un transport.MessagePublisher que anota cuándo se
// publicó y puede fallar a pedido.
type orderedPublisher struct {
	steps *[]string
	err   error
}

type bannedWordChecker struct {
	contains bool
	err      error
	serverID string
	content  string
}

func (c *bannedWordChecker) ContainsBannedWord(_ context.Context, serverID, content string) (bool, error) {
	c.serverID, c.content = serverID, content
	return c.contains, c.err
}

func (p *orderedPublisher) PublishMessageSent(context.Context, bus.MessageSent, string) error {
	*p.steps = append(*p.steps, "publish")
	return p.err
}

func TestMessageSendHandler_BannedWord_RejectsWithoutPersistingOrPublishing(t *testing.T) {
	store := newMemStore()
	memBus := pubsubtest.New()
	checker := &bannedWordChecker{contains: true}
	handler := transport.NewMessageSendHandler(
		memberOfTestChannel(), store, bus.NewPublisher(memBus), discardLogger(),
		transport.WithBannedWords(checker),
	)
	reply := &recordingReplier{}

	handler.HandleMessageSend(context.Background(), reply, testUserID, sendFrame("nope"), testCorrelationID)

	assert.Equal(t, []string{realtime.ErrorCodeBannedWord + "|" + testCorrelationID}, reply.errors)
	assert.Empty(t, reply.acks)
	assert.Empty(t, store.all())
	assert.Empty(t, memBus.Published())
	assert.Equal(t, testServerID, checker.serverID)
	assert.Equal(t, "nope", checker.content)
}

func TestMessageSendHandler_BannedWordLookupFailure_RejectsWithoutPersisting(t *testing.T) {
	store := newMemStore()
	memBus := pubsubtest.New()
	handler := transport.NewMessageSendHandler(
		memberOfTestChannel(), store, bus.NewPublisher(memBus), discardLogger(),
		transport.WithBannedWords(&bannedWordChecker{err: errors.New("mongo down")}),
	)
	reply := &recordingReplier{}

	handler.HandleMessageSend(context.Background(), reply, testUserID, sendFrame("hola"), testCorrelationID)

	assert.Equal(t, []string{realtime.ErrorCodeInternal + "|" + testCorrelationID}, reply.errors)
	assert.Empty(t, reply.acks)
	assert.Empty(t, store.all())
	assert.Empty(t, memBus.Published())
}

func TestMessageSendHandler_NewMessage_PersistsAcksAndPublishes(t *testing.T) {
	store := newMemStore()
	memBus := pubsubtest.New()
	handler := transport.NewMessageSendHandler(memberOfTestChannel(), store, bus.NewPublisher(memBus), discardLogger())
	reply := &recordingReplier{}

	before := time.Now().UTC().Truncate(time.Millisecond)
	handler.HandleMessageSend(context.Background(), reply, testUserID, sendFrame("hola"), testCorrelationID)

	stored := store.all()
	require.Len(t, stored, 1)
	msg := stored[0]
	assert.Equal(t, testChannelID, msg.ChannelID)
	assert.Equal(t, testServerID, msg.ServerID, "el serverId sale de la proyección, el frame no lo trae")
	assert.Equal(t, testUserID, msg.AuthorID, "el autor es la identidad que validó el gateway, no algo que mande el cliente")
	assert.Equal(t, "hola", msg.Content)
	assert.Equal(t, testClientMessageID, msg.ClientMessageID)
	id, err := uuid.Parse(msg.ID)
	require.NoError(t, err)
	assert.Equal(t, uuid.Version(4), id.Version())
	assert.False(t, msg.CreatedAt.Before(before))

	require.Len(t, reply.acks, 1)
	assert.Empty(t, reply.errors)
	assert.Equal(t, msg.ID, reply.acks[0].MessageID)
	assert.Equal(t, testClientMessageID, reply.acks[0].ClientMessageID)
	assert.True(t, msg.CreatedAt.Equal(reply.acks[0].CreatedAt))

	events := memBus.PublishedOf(bus.EventMessageSent)
	require.Len(t, events, 1)
	assert.Equal(t, testCorrelationID, events[0].CorrelationID)
	var data bus.MessageSent
	require.NoError(t, events[0].UnmarshalData(&data))
	assert.Equal(t, msg.ID, data.MessageID)
	assert.Equal(t, testServerID, data.ServerID)
	assert.Equal(t, testUserID, data.AuthorID)
	assert.Equal(t, testClientMessageID, data.ClientMessageID)
	assert.True(t, msg.CreatedAt.Equal(data.CreatedAt))
}

func TestMessageSendHandler_SuspendedServerRejectsWithoutPersisting(t *testing.T) {
	auth := memberOfTestChannel()
	auth.suspended = true
	store := newMemStore()
	memBus := pubsubtest.New()
	handler := transport.NewMessageSendHandler(auth, store, bus.NewPublisher(memBus), discardLogger())
	reply := &recordingReplier{}

	handler.HandleMessageSend(context.Background(), reply, testUserID, sendFrame("hola"), testCorrelationID)

	assert.Empty(t, store.all())
	assert.Empty(t, reply.acks)
	assert.Equal(t, []string{realtime.ErrorCodeForbidden + "|" + testCorrelationID}, reply.errors)
	assert.Empty(t, memBus.PublishedOf(bus.EventMessageSent))
}

func TestMessageSendHandler_AcksBeforePublishing(t *testing.T) {
	var steps []string
	handler := transport.NewMessageSendHandler(memberOfTestChannel(), newMemStore(), &orderedPublisher{steps: &steps}, discardLogger())

	handler.HandleMessageSend(context.Background(), &recordingReplier{steps: &steps}, testUserID, sendFrame("hola"), testCorrelationID)

	assert.Equal(t, []string{"ack", "publish"}, steps)
}

func TestMessageSendHandler_DuplicatedClientMessageID_AcksOriginalAndDoesNotRepublish(t *testing.T) {
	store := newMemStore()
	memBus := pubsubtest.New()
	handler := transport.NewMessageSendHandler(memberOfTestChannel(), store, bus.NewPublisher(memBus), discardLogger())

	first := &recordingReplier{}
	handler.HandleMessageSend(context.Background(), first, testUserID, sendFrame("hola"), testCorrelationID)

	// Mismo clientMessageId, otro correlationId y hasta otro contenido: el
	// reenvío se resuelve con el original, primer write gana.
	retry := &recordingReplier{}
	handler.HandleMessageSend(context.Background(), retry, testUserID, sendFrame("hola de nuevo"), uuid.NewString())

	require.Len(t, first.acks, 1)
	require.Len(t, retry.acks, 1)
	assert.Empty(t, retry.errors, "reenviar tiene que ser seguro: ack, no error")
	assert.Equal(t, first.acks[0], retry.acks[0], "mismo messageId y mismo createdAt que el original")

	require.Len(t, store.all(), 1)
	assert.Equal(t, "hola", store.all()[0].Content)
	assert.Len(t, memBus.PublishedOf(bus.EventMessageSent), 1, "el reenvío no vuelve a publicar")
}

func TestMessageSendHandler_StoreFails_RepliesInternalErrorAndDoesNotPublish(t *testing.T) {
	store := newMemStore()
	store.err = errors.New("mongo down")
	memBus := pubsubtest.New()
	handler := transport.NewMessageSendHandler(memberOfTestChannel(), store, bus.NewPublisher(memBus), discardLogger())
	reply := &recordingReplier{}

	handler.HandleMessageSend(context.Background(), reply, testUserID, sendFrame("hola"), testCorrelationID)

	assert.Equal(t, []string{realtime.ErrorCodeInternal + "|" + testCorrelationID}, reply.errors)
	assert.Empty(t, reply.acks, "sin persistir no hay ack")
	assert.Empty(t, memBus.Published(), "si Mongo falla no sale nada al bus")
}

func TestMessageSendHandler_PublishFails_KeepsAckAndLogsError(t *testing.T) {
	var steps []string
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	store := newMemStore()
	handler := transport.NewMessageSendHandler(memberOfTestChannel(), store, &orderedPublisher{steps: &steps, err: errors.New("broker down")}, logger)
	reply := &recordingReplier{}

	handler.HandleMessageSend(context.Background(), reply, testUserID, sendFrame("hola"), testCorrelationID)

	assert.Len(t, reply.acks, 1)
	assert.Empty(t, reply.errors, "ya está persistido y ackeado: no se le contesta un error después del ack")
	assert.Len(t, store.all(), 1)
	assert.Contains(t, logs.String(), "publish chat.message.sent failed")
	assert.Contains(t, logs.String(), testCorrelationID)
}

func TestMessageSendHandler_Authorization_RejectsWithoutPersistingOrPublishing(t *testing.T) {
	notMember := memberOfTestChannel()
	notMember.members = nil

	channelReadFails := memberOfTestChannel()
	channelReadFails.channelErr = errors.New("mongo down")

	memberReadFails := memberOfTestChannel()
	memberReadFails.memberErr = errors.New("mongo down")

	// Miembro activo, pero el rol no le da SEND_MESSAGES: es el caso que la
	// interfaz esconde y que acá tiene que cortarse igual, porque esconder la
	// caja de mensaje evita el error, no la acción (ADR-0011).
	cannotSend := memberOfTestChannel()
	cannotSend.permissions = map[string]int64{
		testServerID + ":" + testUserID: domain.PermissionViewChannel,
	}

	// Sin ningún permissions-changed aplicado todavía: cero es "sin
	// permisos", no "sin opinión".
	permissionsUnknown := memberOfTestChannel()
	permissionsUnknown.permissions = nil

	permissionsReadFails := memberOfTestChannel()
	permissionsReadFails.permsErr = errors.New("mongo down")

	cases := []struct {
		name     string
		auth     *memAuth
		frame    realtime.MessageSendFrame
		wantCode string
	}{
		{
			name:     "canal que no está en la proyección",
			auth:     memberOfTestChannel(),
			frame:    realtime.MessageSendFrame{ChannelID: "11111111-2222-4333-8444-555555555555", Content: "hola", ClientMessageID: testClientMessageID},
			wantCode: realtime.ErrorCodeChannelNotFound,
		},
		{name: "no es miembro del servidor del canal", auth: notMember, frame: sendFrame("hola"), wantCode: realtime.ErrorCodeForbidden},
		{name: "falla leyendo el canal", auth: channelReadFails, frame: sendFrame("hola"), wantCode: realtime.ErrorCodeInternal},
		{name: "falla leyendo la membresía", auth: memberReadFails, frame: sendFrame("hola"), wantCode: realtime.ErrorCodeInternal},
		{name: "es miembro pero su rol no le da SEND_MESSAGES", auth: cannotSend, frame: sendFrame("hola"), wantCode: realtime.ErrorCodeForbidden},
		{name: "todavía no llegó ningún permiso para ese miembro", auth: permissionsUnknown, frame: sendFrame("hola"), wantCode: realtime.ErrorCodeForbidden},
		{name: "falla leyendo los permisos", auth: permissionsReadFails, frame: sendFrame("hola"), wantCode: realtime.ErrorCodeInternal},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newMemStore()
			memBus := pubsubtest.New()
			handler := transport.NewMessageSendHandler(tc.auth, store, bus.NewPublisher(memBus), discardLogger())
			reply := &recordingReplier{}

			handler.HandleMessageSend(context.Background(), reply, testUserID, tc.frame, testCorrelationID)

			assert.Equal(t, []string{tc.wantCode + "|" + testCorrelationID}, reply.errors)
			assert.Empty(t, reply.acks)
			assert.Empty(t, store.all(), "un envío no autorizado no se persiste")
			assert.Empty(t, memBus.Published(), "ni se publica")
		})
	}
}

func inOneHour() *time.Time {
	until := time.Now().Add(time.Hour)
	return &until
}

func oneHourAgo() *time.Time {
	until := time.Now().Add(-time.Hour)
	return &until
}

func TestMessageSendHandler_MutedMember_RejectsWithMutedWithoutPersistingOrPublishing(t *testing.T) {
	auth := memberOfTestChannel()
	auth.mutedUntil = inOneHour()
	store := newMemStore()
	memBus := pubsubtest.New()
	handler := transport.NewMessageSendHandler(auth, store, bus.NewPublisher(memBus), discardLogger())
	reply := &recordingReplier{}

	handler.HandleMessageSend(context.Background(), reply, testUserID, sendFrame("hola"), testCorrelationID)

	assert.Equal(t, []string{realtime.ErrorCodeMuted + "|" + testCorrelationID}, reply.errors)
	assert.Empty(t, reply.acks)
	assert.Empty(t, store.all(), "un envío de un silenciado no se persiste")
	assert.Empty(t, memBus.Published(), "ni se publica")
}

func TestMessageSendHandler_ExpiredMute_SendsNormally(t *testing.T) {
	auth := memberOfTestChannel()
	auth.mutedUntil = oneHourAgo()
	store := newMemStore()
	memBus := pubsubtest.New()
	handler := transport.NewMessageSendHandler(auth, store, bus.NewPublisher(memBus), discardLogger())
	reply := &recordingReplier{}

	handler.HandleMessageSend(context.Background(), reply, testUserID, sendFrame("hola"), testCorrelationID)

	assert.Empty(t, reply.errors, "al vencer el silencio no hace falta ningún evento: se compara con la hora")
	assert.Len(t, reply.acks, 1)
	assert.Len(t, store.all(), 1)
	assert.Len(t, memBus.PublishedOf(bus.EventMessageSent), 1)
}

// El orden es CHANNEL_NOT_FOUND, FORBIDDEN y recién después MUTED: a quien
// además no puede escribir no se le dice que está silenciado.
func TestMessageSendHandler_MutedMember_ForbiddenWinsOverMuted(t *testing.T) {
	suspended := memberOfTestChannel()
	suspended.mutedUntil = inOneHour()
	suspended.suspended = true

	cannotSend := memberOfTestChannel()
	cannotSend.mutedUntil = inOneHour()
	cannotSend.permissions = map[string]int64{testServerID + ":" + testUserID: domain.PermissionViewChannel}

	notMember := memberOfTestChannel()
	notMember.mutedUntil = inOneHour()
	notMember.members = nil

	for name, auth := range map[string]*memAuth{
		"servidor suspendido": suspended,
		"sin SEND_MESSAGES":   cannotSend,
		"ya no es miembro":    notMember,
	} {
		t.Run(name, func(t *testing.T) {
			handler := transport.NewMessageSendHandler(auth, newMemStore(), bus.NewPublisher(pubsubtest.New()), discardLogger())
			reply := &recordingReplier{}

			handler.HandleMessageSend(context.Background(), reply, testUserID, sendFrame("hola"), testCorrelationID)

			assert.Equal(t, []string{realtime.ErrorCodeForbidden + "|" + testCorrelationID}, reply.errors)
		})
	}
}
