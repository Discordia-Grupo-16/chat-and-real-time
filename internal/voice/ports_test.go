package voice

import (
	"context"
	"sync"
	"time"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// fakeProjection es una access.Projection en memoria. channelErr y memberErr
// simulan una falla de lectura.
type fakeProjection struct {
	channels   map[string]domain.Channel
	members    map[string]domain.MemberAccess // serverID + "/" + userID
	channelErr error
	memberErr  error
	suspended  bool
	suspendErr error
}

func (f *fakeProjection) Channel(_ context.Context, channelID string) (domain.Channel, error) {
	if f.channelErr != nil {
		return domain.Channel{}, f.channelErr
	}
	c, ok := f.channels[channelID]
	if !ok {
		return domain.Channel{}, domain.ErrChannelNotFound
	}
	return c, nil
}

func (f *fakeProjection) MemberAccess(_ context.Context, serverID, userID string) (domain.MemberAccess, error) {
	if f.memberErr != nil {
		return domain.MemberAccess{}, f.memberErr
	}
	return f.members[serverID+"/"+userID], nil
}

func (f *fakeProjection) IsServerSuspended(context.Context, string) (bool, error) {
	return f.suspended, f.suspendErr
}

// fakeSessions es un SessionStore en memoria que registra los Swap.
type fakeSessions struct {
	mu       sync.Mutex
	byUser   map[string]domain.VoiceSession
	swapped  []domain.VoiceSession
	swapErr  error
	getErr   error
	deleted  []domain.VoiceSession
	channels []string
}

func newFakeSessions() *fakeSessions {
	return &fakeSessions{byUser: map[string]domain.VoiceSession{}}
}

func (f *fakeSessions) Swap(_ context.Context, s domain.VoiceSession) (*domain.VoiceSession, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.swapErr != nil {
		return nil, f.swapErr
	}
	f.swapped = append(f.swapped, s)
	previous, ok := f.byUser[s.UserID]
	f.byUser[s.UserID] = s
	if !ok {
		return nil, nil
	}
	return &previous, nil
}

func (f *fakeSessions) Get(_ context.Context, userID string) (*domain.VoiceSession, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return nil, f.getErr
	}
	s, ok := f.byUser[userID]
	if !ok {
		return nil, nil
	}
	return &s, nil
}

func (f *fakeSessions) ByServer(_ context.Context, serverID string) ([]domain.VoiceSession, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sessions := make([]domain.VoiceSession, 0)
	for _, session := range f.byUser {
		if session.ServerID == serverID {
			sessions = append(sessions, session)
		}
	}
	return sessions, nil
}

func (f *fakeSessions) DeleteIfUnchanged(_ context.Context, s domain.VoiceSession) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, s)
	current, ok := f.byUser[s.UserID]
	if ok && current.ChannelID == s.ChannelID && current.JoinedAt.Equal(s.JoinedAt) {
		delete(f.byUser, s.UserID)
	}
	return nil
}

func (f *fakeSessions) DeleteByChannel(_ context.Context, channelID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.channels = append(f.channels, channelID)
	for user, s := range f.byUser {
		if s.ChannelID == channelID {
			delete(f.byUser, user)
		}
	}
	return nil
}

// fakeRoster es un RosterStore en memoria. stale hace que Save responda
// applied=false, como cuando ya hay una foto más nueva.
type fakeRoster struct {
	mu        sync.Mutex
	saved     []domain.VoiceRoom
	deleted   []string
	stale     bool
	saveErr   error
	deleteErr error
}

func (f *fakeRoster) Save(_ context.Context, room domain.VoiceRoom) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.saveErr != nil {
		return false, f.saveErr
	}
	f.saved = append(f.saved, room)
	return !f.stale, nil
}

func (f *fakeRoster) ByServer(context.Context, string) ([]domain.VoiceRoom, error) {
	return nil, nil
}

func (f *fakeRoster) DeleteByChannel(_ context.Context, channelID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, channelID)
	return f.deleteErr
}

// publishCall es una llamada registrada a fakeParticipantsPublisher.
type publishCall struct {
	room          domain.VoiceRoom
	correlationID string
}

// fakeParticipantsPublisher es un ParticipantsPublisher que registra las
// llamadas.
type fakeParticipantsPublisher struct {
	mu        sync.Mutex
	published []publishCall
	err       error
}

func (f *fakeParticipantsPublisher) PublishVoiceParticipantsChanged(_ context.Context, room domain.VoiceRoom, correlationID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.published = append(f.published, publishCall{room: room, correlationID: correlationID})
	return f.err
}

// signCall es una llamada registrada a fakeSigner.Sign.
type signCall struct {
	userID     string
	roomName   string
	canPublish bool
}

// fakeSigner es un TokenSigner que devuelve un token predecible.
type fakeSigner struct {
	mu    sync.Mutex
	calls []signCall
	err   error
}

func (f *fakeSigner) Sign(userID, roomName string, canPublish bool) (domain.VoiceToken, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, signCall{userID: userID, roomName: roomName, canPublish: canPublish})
	if f.err != nil {
		return domain.VoiceToken{}, f.err
	}
	return domain.VoiceToken{
		Token:     "token-" + userID + "-" + roomName,
		URL:       "wss://livekit.test",
		RoomName:  roomName,
		ExpiresAt: time.Date(2026, 10, 12, 12, 10, 0, 0, time.UTC),
	}, nil
}

// evictCall es una llamada registrada a fakeRooms.Evict, con el deadline del
// contexto que recibió.
type evictCall struct {
	eviction    Eviction
	deadline    time.Time
	hasDeadline bool
}

// fakeRooms es un RoomAdmin que registra las llamadas.
type fakeRooms struct {
	mu           sync.Mutex
	evicts       []evictCall
	deleted      []string
	permissions  []permissionCall
	permErr      error
	evictErr     error
	deleteErr    error
	participants []domain.VoiceParticipant // lo que devuelve ListParticipants
	listed       []string                  // salas con las que se llamó a ListParticipants
	listErr      error
	onList       func() // se ejecuta dentro de ListParticipants, para simular que pasa el tiempo
	listDeadline time.Time
	listHasLimit bool
}

func (f *fakeRooms) ListParticipants(ctx context.Context, roomName string) ([]domain.VoiceParticipant, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listed = append(f.listed, roomName)
	f.listDeadline, f.listHasLimit = ctx.Deadline()
	if f.onList != nil {
		f.onList()
	}
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.participants, nil
}

func (f *fakeRooms) Evict(ctx context.Context, e Eviction) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	deadline, ok := ctx.Deadline()
	f.evicts = append(f.evicts, evictCall{eviction: e, deadline: deadline, hasDeadline: ok})
	return f.evictErr
}

// permissionCall es una llamada registrada a fakeRooms.SetPublishPermission, con
// el deadline del contexto que recibió.
type permissionCall struct {
	permission  PublishPermission
	hasDeadline bool
}

func (f *fakeRooms) SetPublishPermission(ctx context.Context, p PublishPermission) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := ctx.Deadline()
	f.permissions = append(f.permissions, permissionCall{permission: p, hasDeadline: ok})
	return f.permErr
}

func (f *fakeRooms) DeleteRoom(_ context.Context, roomName string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, roomName)
	return f.deleteErr
}
