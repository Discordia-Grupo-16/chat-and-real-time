package livekit

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twitchtv/twirp"
	"google.golang.org/protobuf/proto"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/voice"
)

const twirpPrefix = "/twirp/livekit.RoomService/"

// roomCall es una llamada recibida por fakeRoomService.
type roomCall struct {
	method  string
	request proto.Message
}

// fakeRoomService es un servidor Twirp mínimo de la API de salas de LiveKit.
// errors fija, por método, el código de error Twirp a devolver.
type fakeRoomService struct {
	mu           sync.Mutex
	calls        []roomCall
	errors       map[string]twirp.ErrorCode
	delay        time.Duration
	participants []*livekit.ParticipantInfo // lo que responde ListParticipants
}

func (f *fakeRoomService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	method := strings.TrimPrefix(r.URL.Path, twirpPrefix)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var request, response proto.Message
	switch method {
	case "UpdateParticipant":
		request, response = &livekit.UpdateParticipantRequest{}, &livekit.ParticipantInfo{}
	case "RemoveParticipant":
		request, response = &livekit.RoomParticipantIdentity{}, &livekit.RemoveParticipantResponse{}
	case "DeleteRoom":
		request, response = &livekit.DeleteRoomRequest{}, &livekit.DeleteRoomResponse{}
	case "ListParticipants":
		request = &livekit.ListParticipantsRequest{}
		response = &livekit.ListParticipantsResponse{Participants: f.participants}
	default:
		http.NotFound(w, r)
		return
	}
	if err := proto.Unmarshal(body, request); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	f.mu.Lock()
	f.calls = append(f.calls, roomCall{method: method, request: request})
	code, failing := f.errors[method]
	delay := f.delay
	f.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
	}
	if failing {
		_ = twirp.WriteError(w, twirp.NewError(code, "fake error"))
		return
	}
	out, err := proto.Marshal(response)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/protobuf")
	_, _ = w.Write(out)
}

func (f *fakeRoomService) methods() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	methods := make([]string, 0, len(f.calls))
	for _, c := range f.calls {
		methods = append(methods, c.method)
	}
	return methods
}

func (f *fakeRoomService) request(t *testing.T, method string) proto.Message {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.calls {
		if c.method == method {
			return c.request
		}
	}
	t.Fatalf("no se llamó a %s", method)
	return nil
}

// newRoomAdminFor levanta el servidor falso y arma un RoomAdmin con la URL
// ws:// (el adaptador la tiene que convertir a http://).
func newRoomAdminFor(t *testing.T, service *fakeRoomService) *RoomAdmin {
	t.Helper()
	server := httptest.NewServer(service)
	t.Cleanup(server.Close)
	return NewRoomAdmin(strings.Replace(server.URL, "http://", "ws://", 1), testAPIKey, testAPISecret)
}

var testEviction = voice.Eviction{
	RoomName:     testRoomName,
	Identity:     testUserID,
	Reason:       domain.VoiceDisconnectReasonKicked,
	RevokeBefore: fixedNow,
}

func TestRoomAdmin_Evict(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		errors          map[string]twirp.ErrorCode
		expectedMethods []string
		expectErr       bool
	}{
		{
			name:            "actualiza el atributo y después saca al participante",
			expectedMethods: []string{"UpdateParticipant", "RemoveParticipant"},
		},
		{
			name:            "saca al participante aunque la actualización no lo encuentre",
			errors:          map[string]twirp.ErrorCode{"UpdateParticipant": twirp.NotFound},
			expectedMethods: []string{"UpdateParticipant", "RemoveParticipant"},
		},
		{
			name: "no encontrado en las dos llamadas no es error",
			errors: map[string]twirp.ErrorCode{
				"UpdateParticipant": twirp.NotFound,
				"RemoveParticipant": twirp.NotFound,
			},
			expectedMethods: []string{"UpdateParticipant", "RemoveParticipant"},
		},
		{
			name:            "la actualización no disponible es error",
			errors:          map[string]twirp.ErrorCode{"UpdateParticipant": twirp.Unavailable},
			expectedMethods: []string{"UpdateParticipant"},
			expectErr:       true,
		},
		{
			name:            "falla interna al sacar al participante es error",
			errors:          map[string]twirp.ErrorCode{"RemoveParticipant": twirp.Internal},
			expectedMethods: []string{"UpdateParticipant", "RemoveParticipant"},
			expectErr:       true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			service := &fakeRoomService{errors: tt.errors}
			admin := newRoomAdminFor(t, service)

			err := admin.Evict(context.Background(), testEviction)

			if tt.expectErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.expectedMethods, service.methods())
		})
	}
}

func TestRoomAdmin_EvictSendsReasonAndRevocation(t *testing.T) {
	t.Parallel()
	service := &fakeRoomService{}
	admin := newRoomAdminFor(t, service)

	require.NoError(t, admin.Evict(context.Background(), testEviction))

	update, ok := service.request(t, "UpdateParticipant").(*livekit.UpdateParticipantRequest)
	require.True(t, ok)
	assert.Equal(t, testRoomName, update.GetRoom())
	assert.Equal(t, testUserID, update.GetIdentity())
	assert.Equal(t,
		map[string]string{domain.VoiceDisconnectReasonAttribute: string(domain.VoiceDisconnectReasonKicked)},
		update.GetAttributes())

	remove, ok := service.request(t, "RemoveParticipant").(*livekit.RoomParticipantIdentity)
	require.True(t, ok)
	assert.Equal(t, testRoomName, remove.GetRoom())
	assert.Equal(t, testUserID, remove.GetIdentity())
	assert.Equal(t, fixedNow.Unix(), remove.GetRevokeTokenTs())
}

func TestRoomAdmin_EvictHonoursContextDeadline(t *testing.T) {
	t.Parallel()
	service := &fakeRoomService{delay: time.Second}
	admin := newRoomAdminFor(t, service)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := admin.Evict(ctx, testEviction)

	assert.Error(t, err)
	assert.Less(t, time.Since(start), 900*time.Millisecond)
}

func participantInfo(identity string, state livekit.ParticipantInfo_State, joinedAt time.Time) *livekit.ParticipantInfo {
	return &livekit.ParticipantInfo{Identity: identity, State: state, JoinedAt: joinedAt.Unix()}
}

func TestRoomAdmin_ListParticipants(t *testing.T) {
	t.Parallel()

	const (
		alice = "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
		bob   = "b2c3d4e5-f6a7-4b8c-9d0e-1f2a3b4c5d6e"
		carol = "c3d4e5f6-a7b8-4c9d-8e0f-2a3b4c5d6e7f"
	)
	tests := []struct {
		name         string
		participants []*livekit.ParticipantInfo
		errors       map[string]twirp.ErrorCode
		expected     []domain.VoiceParticipant
		expectErr    bool
	}{
		{
			name: "returns the participants ordered by join time",
			participants: []*livekit.ParticipantInfo{
				participantInfo(bob, livekit.ParticipantInfo_ACTIVE, fixedNow.Add(2*time.Second)),
				participantInfo(alice, livekit.ParticipantInfo_ACTIVE, fixedNow),
			},
			expected: []domain.VoiceParticipant{
				{UserID: alice, JoinedAt: fixedNow},
				{UserID: bob, JoinedAt: fixedNow.Add(2 * time.Second)},
			},
		},
		{
			name: "breaks a join time tie by user id",
			participants: []*livekit.ParticipantInfo{
				participantInfo(carol, livekit.ParticipantInfo_ACTIVE, fixedNow),
				participantInfo(bob, livekit.ParticipantInfo_ACTIVE, fixedNow),
			},
			expected: []domain.VoiceParticipant{
				{UserID: bob, JoinedAt: fixedNow},
				{UserID: carol, JoinedAt: fixedNow},
			},
		},
		{
			name: "drops the disconnected participants",
			participants: []*livekit.ParticipantInfo{
				participantInfo(alice, livekit.ParticipantInfo_ACTIVE, fixedNow),
				participantInfo(bob, livekit.ParticipantInfo_DISCONNECTED, fixedNow),
				participantInfo(carol, livekit.ParticipantInfo_JOINING, fixedNow.Add(time.Second)),
			},
			expected: []domain.VoiceParticipant{
				{UserID: alice, JoinedAt: fixedNow},
				{UserID: carol, JoinedAt: fixedNow.Add(time.Second)},
			},
		},
		{
			name:     "an empty room is an empty list",
			expected: []domain.VoiceParticipant{},
		},
		{
			name:     "a room that does not exist is an empty list",
			errors:   map[string]twirp.ErrorCode{"ListParticipants": twirp.NotFound},
			expected: []domain.VoiceParticipant{},
		},
		{
			name:      "an unavailable LiveKit is an error",
			errors:    map[string]twirp.ErrorCode{"ListParticipants": twirp.Unavailable},
			expectErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			service := &fakeRoomService{errors: tt.errors, participants: tt.participants}
			admin := newRoomAdminFor(t, service)

			participants, err := admin.ListParticipants(context.Background(), testRoomName)

			if tt.expectErr {
				require.Error(t, err)
				assert.Nil(t, participants)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.expected, participants)
			}
			request, ok := service.request(t, "ListParticipants").(*livekit.ListParticipantsRequest)
			require.True(t, ok)
			assert.Equal(t, testRoomName, request.GetRoom())
		})
	}
}

func TestRoomAdmin_DeleteRoom(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		errors    map[string]twirp.ErrorCode
		expectErr bool
	}{
		{name: "borra la sala"},
		{name: "sala no encontrada no es error", errors: map[string]twirp.ErrorCode{"DeleteRoom": twirp.NotFound}},
		{name: "no disponible es error", errors: map[string]twirp.ErrorCode{"DeleteRoom": twirp.Unavailable}, expectErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			service := &fakeRoomService{errors: tt.errors}
			admin := newRoomAdminFor(t, service)

			err := admin.DeleteRoom(context.Background(), testRoomName)

			if tt.expectErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			request, ok := service.request(t, "DeleteRoom").(*livekit.DeleteRoomRequest)
			require.True(t, ok)
			assert.Equal(t, testRoomName, request.GetRoom())
		})
	}
}
