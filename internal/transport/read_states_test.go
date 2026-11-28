package transport_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"
)

const (
	otherUserID    = "bbbbbbbb-0000-4000-8000-000000000001"
	secondChannel  = "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a02"
	voiceChannel   = "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a03"
	hiddenServerID = "0b9a3f57-2a71-4c1e-8f2a-7c1d4b2e9c99"
	hiddenChannel  = "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a04"
)

var readBase = time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)

// msgID da un UUID estable y distinto por n, para que el body del PUT sea válido.
func msgID(n int) string { return fmt.Sprintf("11111111-0000-4000-8000-%012d", n) }

func readMsg(n int, channelID, serverID, authorID string) domain.Message {
	return domain.Message{
		ID: msgID(n), ChannelID: channelID, ServerID: serverID, AuthorID: authorID,
		Content: "m", CreatedAt: readBase.Add(time.Duration(n) * time.Minute), ClientMessageID: msgID(1000 + n),
	}
}

// memReadProjection es la proyección de memberOfTestChannel más lo que piden
// los endpoints de lectura: los servidores activos y los canales de texto.
type memReadProjection struct {
	*memAuth
	servers  []string
	channels []domain.Channel
	err      error
	// contexts son los roles y el ingreso del usuario por servidor (SCRUM-47).
	contexts     map[string]domain.MentionContext
	contextErr   error
	contextCalls int
}

func (p *memReadProjection) ActiveServers(context.Context, string) ([]string, error) {
	return p.servers, p.err
}

func (p *memReadProjection) TextChannels(_ context.Context, serverIDs []string) ([]domain.Channel, error) {
	if p.err != nil {
		return nil, p.err
	}
	var out []domain.Channel
	for _, c := range p.channels {
		for _, s := range serverIDs {
			if c.ServerID == s && c.Type == domain.ChannelTypeText {
				out = append(out, c)
			}
		}
	}
	return out, nil
}

type memReadMessages struct {
	msgs []domain.Message
	err  error
	// countErr y countCalls son de CountMentions (SCRUM-47).
	countErr   error
	countCalls []countCall
}

func (m *memReadMessages) Find(_ context.Context, channelID, messageID string) (domain.Message, error) {
	if m.err != nil {
		return domain.Message{}, m.err
	}
	for _, msg := range m.msgs {
		if msg.ID == messageID && msg.ChannelID == channelID {
			return msg, nil
		}
	}
	return domain.Message{}, domain.ErrMessageNotFound
}

func (m *memReadMessages) LastMessages(_ context.Context, channelIDs []string) (map[string]domain.Message, error) {
	if m.err != nil {
		return nil, m.err
	}
	last := map[string]domain.Message{}
	for _, id := range channelIDs {
		for _, msg := range m.msgs {
			if msg.ChannelID != id {
				continue
			}
			cur, ok := last[id]
			pos := domain.ReadState{LastReadAt: msg.CreatedAt, LastReadMessageID: msg.ID}
			curPos := domain.ReadState{LastReadAt: cur.CreatedAt, LastReadMessageID: cur.ID}
			if !ok || pos.Advances(curPos) {
				last[id] = msg
			}
		}
	}
	return last, nil
}

// memReadStates tiene la misma semántica que repository.ReadStateStore: un
// estado solo avanza.
type memReadStates struct {
	mu  sync.Mutex
	by  map[string]domain.ReadState // por userID|channelID
	err error
}

func newMemReadStates() *memReadStates { return &memReadStates{by: map[string]domain.ReadState{}} }

func (s *memReadStates) Advance(_ context.Context, st domain.ReadState) (domain.ReadState, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return domain.ReadState{}, false, s.err
	}
	key := st.UserID + "|" + st.ChannelID
	if cur, ok := s.by[key]; ok && !st.Advances(cur) {
		return cur, false, nil
	}
	s.by[key] = st
	return st, true, nil
}

func (s *memReadStates) ListByUser(_ context.Context, userID string) ([]domain.ReadState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	var out []domain.ReadState
	for _, st := range s.by {
		if st.UserID == userID {
			out = append(out, st)
		}
	}
	return out, nil
}

func (s *memReadStates) AdvanceMany(ctx context.Context, userID string, states []domain.ReadState) ([]domain.ReadState, error) {
	var changed []domain.ReadState
	for _, st := range states {
		st.UserID = userID
		got, applied, err := s.Advance(ctx, st)
		if err != nil {
			return nil, err
		}
		if applied {
			changed = append(changed, got)
		}
	}
	return changed, nil
}

func (s *memReadStates) get(userID, channelID string) (domain.ReadState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.by[userID+"|"+channelID]
	return st, ok
}

type readFixture struct {
	projection *memReadProjection
	messages   *memReadMessages
	states     *memReadStates
	publisher  *readStatePublisherSpy
	handler    *transport.ReadStates
	srv        *httptest.Server
}

// readStatePublisherSpy anota lo que le piden publicar y con qué contexto.
type readStatePublisherSpy struct {
	mu            sync.Mutex
	updates       []bus.ReadStateUpdated
	correlationID string
	ctxErr        error
	err           error
}

func (p *readStatePublisherSpy) PublishReadStateUpdated(ctx context.Context, update bus.ReadStateUpdated, correlationID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.updates = append(p.updates, update)
	p.correlationID = correlationID
	p.ctxErr = ctx.Err()
	return p.err
}

func (p *readStatePublisherSpy) published() []bus.ReadStateUpdated {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]bus.ReadStateUpdated(nil), p.updates...)
}

// newReadFixture arma el caso feliz: testUserID es miembro activo con
// VIEW_CHANNEL de testServerID, que tiene dos canales de texto y uno de voz.
func newReadFixture(t *testing.T, msgs ...domain.Message) *readFixture {
	t.Helper()
	auth := memberOfTestChannel()
	text := func(id string) domain.Channel {
		return domain.Channel{ID: id, ServerID: testServerID, Name: "c", Type: domain.ChannelTypeText}
	}
	channels := []domain.Channel{
		text(testChannelID), text(secondChannel),
		{ID: voiceChannel, ServerID: testServerID, Name: "voz", Type: domain.ChannelTypeVoice},
		{ID: hiddenChannel, ServerID: hiddenServerID, Name: "oculto", Type: domain.ChannelTypeText},
	}
	for _, c := range channels {
		auth.channels[c.ID] = c
	}
	f := &readFixture{
		projection: &memReadProjection{memAuth: auth, servers: []string{testServerID}, channels: channels},
		messages:   &memReadMessages{msgs: msgs},
		states:     newMemReadStates(),
		publisher:  &readStatePublisherSpy{},
	}
	h := transport.NewReadStates(f.projection, f.messages, f.states, f.publisher, discardLogger())
	f.handler = h
	mux := http.NewServeMux()
	mux.HandleFunc("GET /users/me/unread", h.Unread)
	mux.HandleFunc("PUT /channels/{channelId}/read", h.MarkRead)
	mux.HandleFunc("PUT /users/me/read-all", h.MarkAllRead)
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

// httpReply es lo que los tests miran de una respuesta. do ya leyó y cerró el
// body, así que no devuelve el *http.Response: nadie tiene que cerrarlo.
type httpReply struct {
	StatusCode int
	Header     http.Header
}

func (f *readFixture) do(t *testing.T, method, path, userID, body string) (httpReply, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, f.srv.URL+path, strings.NewReader(body))
	require.NoError(t, err)
	if userID != "" {
		req.Header.Set("X-User-Id", userID)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return httpReply{StatusCode: resp.StatusCode, Header: resp.Header}, raw
}

type unreadItem struct {
	ChannelID         string  `json:"channelId"`
	ServerID          string  `json:"serverId"`
	LastMessageID     string  `json:"lastMessageId"`
	LastReadMessageID *string `json:"lastReadMessageId"`
	Unread            bool    `json:"unread"`
	MentionCount      int     `json:"mentionCount"`
	NotificationLevel string  `json:"notificationLevel"`
}

func (f *readFixture) unread(t *testing.T, userID string) map[string]unreadItem {
	t.Helper()
	resp, raw := f.do(t, http.MethodGet, "/users/me/unread", userID, "")
	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
	var body struct {
		Data []unreadItem `json:"data"`
	}
	require.NoError(t, json.Unmarshal(raw, &body))
	out := map[string]unreadItem{}
	for _, it := range body.Data {
		out[it.ChannelID] = it
	}
	return out
}

func putRead(channelID, messageID string) (path, body string) {
	return "/channels/" + channelID + "/read", fmt.Sprintf(`{"messageId":%q}`, messageID)
}

// --- GET /users/me/unread ---------------------------------------------------

func TestUnread_RequiresIdentity(t *testing.T) {
	f := newReadFixture(t)

	resp, _ := f.do(t, http.MethodGet, "/users/me/unread", "", "")

	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	assert.Equal(t, "application/problem+json", resp.Header.Get("Content-Type"))
}

// CA1 de SCRUM-75.
func TestUnread_ChannelWithMessagesFromOthersAndNeverReadIsUnread(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))

	got := f.unread(t, testUserID)

	require.Contains(t, got, testChannelID)
	item := got[testChannelID]
	assert.True(t, item.Unread)
	assert.Nil(t, item.LastReadMessageID, "got = a read message, want null: the user never marked this channel")
	assert.Equal(t, msgID(1), item.LastMessageID)
	assert.Equal(t, testServerID, item.ServerID)
	assert.Zero(t, item.MentionCount, "nobody mentioned the user")
}

func TestUnread_ReadUpToTheLastMessageIsNotUnread(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	path, body := putRead(testChannelID, msgID(1))
	resp, raw := f.do(t, http.MethodPut, path, testUserID, body)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))

	item := f.unread(t, testUserID)[testChannelID]

	assert.False(t, item.Unread)
	require.NotNil(t, item.LastReadMessageID)
	assert.Equal(t, msgID(1), *item.LastReadMessageID)
}

func TestUnread_NewMessageAfterReadingMakesItUnreadAgain(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	path, body := putRead(testChannelID, msgID(1))
	f.do(t, http.MethodPut, path, testUserID, body)
	f.messages.msgs = append(f.messages.msgs, readMsg(2, testChannelID, testServerID, otherUserID))

	item := f.unread(t, testUserID)[testChannelID]

	assert.True(t, item.Unread)
	assert.Equal(t, msgID(2), item.LastMessageID)
}

// Nadie tiene que "leer" lo que acaba de escribir.
func TestUnread_LastMessageFromTheUserIsNeverUnread(t *testing.T) {
	f := newReadFixture(t,
		readMsg(1, testChannelID, testServerID, otherUserID),
		readMsg(2, testChannelID, testServerID, testUserID),
	)

	item := f.unread(t, testUserID)[testChannelID]

	assert.False(t, item.Unread, "got = unread, want read: the user wrote the last message")
}

func TestUnread_OnlyVisibleTextChannelsWithMessages(t *testing.T) {
	f := newReadFixture(t,
		readMsg(1, testChannelID, testServerID, otherUserID),
		readMsg(2, voiceChannel, testServerID, otherUserID),
		readMsg(3, hiddenChannel, hiddenServerID, otherUserID),
		// secondChannel no tiene mensajes
	)

	got := f.unread(t, testUserID)

	assert.Len(t, got, 1)
	assert.Contains(t, got, testChannelID)
	assert.NotContains(t, got, secondChannel, "a channel with no messages has nothing to be unread")
	assert.NotContains(t, got, voiceChannel, "voice channels have no history")
	assert.NotContains(t, got, hiddenChannel, "a server the user cannot see must not leak an indicator")
}

// CA2 de SCRUM-75: el cliente deriva el servidor de sus canales, así que cada
// elemento tiene que traer su serverId.
func TestUnread_EachChannelCarriesItsServerSoTheClientCanDeriveTheServerIndicator(t *testing.T) {
	f := newReadFixture(t,
		readMsg(1, testChannelID, testServerID, otherUserID),
		readMsg(2, secondChannel, testServerID, otherUserID),
	)

	got := f.unread(t, testUserID)

	assert.Equal(t, testServerID, got[testChannelID].ServerID)
	assert.Equal(t, testServerID, got[secondChannel].ServerID)
}

// rawUnreadItem devuelve el elemento del canal tal como viaja en el JSON, para
// ver lo que un struct esconde: un campo en null y uno ausente se leen igual.
func (f *readFixture) rawUnreadItem(t *testing.T, userID, channelID string) map[string]any {
	t.Helper()
	resp, raw := f.do(t, http.MethodGet, "/users/me/unread", userID, "")
	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
	var body struct {
		Data []map[string]any `json:"data"`
	}
	require.NoError(t, json.Unmarshal(raw, &body))
	for _, item := range body.Data {
		if item["channelId"] == channelID {
			return item
		}
	}
	require.Failf(t, "channel missing", "got = %s, want an item for %s", raw, channelID)
	return nil
}

// El cliente ordena lo leído contra el último mensaje por (fecha, id), porque
// los UUID v4 no se pueden ordenar. Sin las dos fechas no sabría qué hacer con
// un read-state.updated que apunta a un mensaje distinto del último.
func TestUnread_CarriesTheDatesTheClientOrdersReadsBy(t *testing.T) {
	first := readMsg(1, testChannelID, testServerID, otherUserID)
	second := readMsg(2, testChannelID, testServerID, otherUserID)
	f := newReadFixture(t, first)
	path, body := putRead(testChannelID, first.ID)
	resp, raw := f.do(t, http.MethodPut, path, testUserID, body)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
	f.messages.msgs = append(f.messages.msgs, second)

	item := f.rawUnreadItem(t, testUserID, testChannelID)

	assert.Equal(t, second.CreatedAt.Format(time.RFC3339Nano), item["lastMessageAt"],
		"lastMessageAt has to be the date of the channel's last message")
	assert.Equal(t, first.CreatedAt.Format(time.RFC3339Nano), item["lastReadAt"],
		"lastReadAt has to be the date of the read message, not the time it was marked")
}

// null y no ausente: el contrato lo declara obligatorio, igual que
// lastReadMessageId.
func TestUnread_NeverReadChannelHasNullLastReadAt(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))

	item := f.rawUnreadItem(t, testUserID, testChannelID)

	value, present := item["lastReadAt"]
	assert.True(t, present, "got = no lastReadAt key, want null")
	assert.Nil(t, value)
	assert.NotEmpty(t, item["lastMessageAt"], "a channel with messages always has a last message date")
}

// Las fechas salen en UTC, igual que las de los PUT y las del frame.
func TestUnread_DatesAreInUTC(t *testing.T) {
	msg := readMsg(1, testChannelID, testServerID, otherUserID)
	msg.CreatedAt = msg.CreatedAt.In(time.FixedZone("ART", -3*60*60))
	f := newReadFixture(t, msg)
	path, body := putRead(testChannelID, msg.ID)
	resp, raw := f.do(t, http.MethodPut, path, testUserID, body)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))

	item := f.rawUnreadItem(t, testUserID, testChannelID)

	want := msg.CreatedAt.UTC().Format(time.RFC3339Nano)
	assert.Equal(t, want, item["lastMessageAt"])
	assert.Equal(t, want, item["lastReadAt"])
}

func TestUnread_NothingToShowIsAnEmptyArrayNotNull(t *testing.T) {
	f := newReadFixture(t)

	_, raw := f.do(t, http.MethodGet, "/users/me/unread", testUserID, "")

	assert.JSONEq(t, `{"data":[]}`, string(raw), "a null would break a client that maps over data")
}

func TestUnread_InfrastructureErrorIs500WithoutTheCause(t *testing.T) {
	f := newReadFixture(t)
	f.states.err = errors.New("mongo exploded at 10.0.0.7")

	resp, raw := f.do(t, http.MethodGet, "/users/me/unread", testUserID, "")

	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	assert.Equal(t, "application/problem+json", resp.Header.Get("Content-Type"))
	assert.NotContains(t, string(raw), "10.0.0.7", "the cause goes to the logs, never to the response body")
}

// --- PUT /channels/{channelId}/read ----------------------------------------

func TestMarkRead_StoresTheStateAndReturnsIt(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	path, body := putRead(testChannelID, msgID(1))

	resp, raw := f.do(t, http.MethodPut, path, testUserID, body)

	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
	var out struct {
		Data struct {
			ChannelID         string    `json:"channelId"`
			ServerID          string    `json:"serverId"`
			LastReadMessageID string    `json:"lastReadMessageId"`
			LastReadAt        time.Time `json:"lastReadAt"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(raw, &out))
	assert.Equal(t, testChannelID, out.Data.ChannelID)
	assert.Equal(t, testServerID, out.Data.ServerID)
	assert.Equal(t, msgID(1), out.Data.LastReadMessageID)
	assert.True(t, out.Data.LastReadAt.Equal(readBase.Add(time.Minute)),
		"got = %s, want the createdAt of the message, not the time of the request", out.Data.LastReadAt)
	_, saved := f.states.get(testUserID, testChannelID)
	assert.True(t, saved)
}

// Un reintento o la otra pestaña: no es un error, y la respuesta es el estado
// vigente para que el cliente quede consistente.
func TestMarkRead_OlderMessageKeepsTheNewerStateAndAnswers200WithIt(t *testing.T) {
	f := newReadFixture(t,
		readMsg(1, testChannelID, testServerID, otherUserID),
		readMsg(2, testChannelID, testServerID, otherUserID),
	)
	newer, newerBody := putRead(testChannelID, msgID(2))
	f.do(t, http.MethodPut, newer, testUserID, newerBody)
	older, olderBody := putRead(testChannelID, msgID(1))

	resp, raw := f.do(t, http.MethodPut, older, testUserID, olderBody)

	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
	var out struct {
		Data struct {
			LastReadMessageID string `json:"lastReadMessageId"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(raw, &out))
	assert.Equal(t, msgID(2), out.Data.LastReadMessageID, "an older PUT must not undo a newer read")
}

func TestMarkRead_RequiresIdentity(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	path, body := putRead(testChannelID, msgID(1))

	resp, _ := f.do(t, http.MethodPut, path, "", body)

	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
}

func TestMarkRead_UnknownChannelIs404(t *testing.T) {
	f := newReadFixture(t)
	path, body := putRead("6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9aff", msgID(1))

	resp, _ := f.do(t, http.MethodPut, path, testUserID, body)

	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func TestMarkRead_NotAMemberIs403(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	path, body := putRead(testChannelID, msgID(1))

	resp, _ := f.do(t, http.MethodPut, path, otherUserID, body)

	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
	_, saved := f.states.get(otherUserID, testChannelID)
	assert.False(t, saved, "a forbidden request must not write anything")
}

func TestMarkRead_MemberWithoutViewChannelIs403(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	f.projection.permissions[testServerID+":"+testUserID] = domain.PermissionSendMessages
	path, body := putRead(testChannelID, msgID(1))

	resp, _ := f.do(t, http.MethodPut, path, testUserID, body)

	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
}

// Leer no necesita poder escribir: se pide VIEW_CHANNEL y no SEND_MESSAGES.
func TestMarkRead_ViewChannelWithoutSendMessagesIsEnough(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	f.projection.permissions[testServerID+":"+testUserID] = domain.PermissionViewChannel
	path, body := putRead(testChannelID, msgID(1))

	resp, raw := f.do(t, http.MethodPut, path, testUserID, body)

	assert.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
}

// Se autoriza antes de mirar el body: a quien no puede ver el canal no se le
// contesta nada sobre su pedido.
func TestMarkRead_AuthorizesBeforeReadingTheBody(t *testing.T) {
	f := newReadFixture(t)

	resp, _ := f.do(t, http.MethodPut, "/channels/"+testChannelID+"/read", otherUserID, "no es json")

	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
}

func TestMarkRead_InvalidBodyIs400(t *testing.T) {
	f := newReadFixture(t)
	for name, body := range map[string]string{
		"not json":               "hola",
		"empty body":             "",
		"missing messageId":      `{}`,
		"messageId not a UUID":   `{"messageId":"123"}`,
		"messageId not a string": `{"messageId":42}`,
	} {
		t.Run(name, func(t *testing.T) {
			resp, _ := f.do(t, http.MethodPut, "/channels/"+testChannelID+"/read", testUserID, body)

			assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
		})
	}
}

// El mensaje de otro canal no se resuelve: si se resolviera, se podría marcar
// leído un canal con un mensaje que no es de ahí.
func TestMarkRead_MessageOfAnotherChannelIs404(t *testing.T) {
	f := newReadFixture(t, readMsg(1, secondChannel, testServerID, otherUserID))
	path, body := putRead(testChannelID, msgID(1))

	resp, _ := f.do(t, http.MethodPut, path, testUserID, body)

	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
	_, saved := f.states.get(testUserID, testChannelID)
	assert.False(t, saved)
}

func TestMarkRead_StoreErrorIs500WithoutTheCause(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	f.states.err = errors.New("disk full on shard-3")
	path, body := putRead(testChannelID, msgID(1))

	resp, raw := f.do(t, http.MethodPut, path, testUserID, body)

	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	assert.NotContains(t, string(raw), "shard-3")
}

// --- PUT /users/me/read-all -------------------------------------------------

// CA2 de SCRUM-76.
func TestMarkAllRead_LeavesNothingUnread(t *testing.T) {
	f := newReadFixture(t,
		readMsg(1, testChannelID, testServerID, otherUserID),
		readMsg(2, secondChannel, testServerID, otherUserID),
	)

	resp, raw := f.do(t, http.MethodPut, "/users/me/read-all", testUserID, "")

	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
	var out struct {
		Data []struct {
			ChannelID string `json:"channelId"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(raw, &out))
	assert.Len(t, out.Data, 2)
	for ch, item := range f.unread(t, testUserID) {
		assert.False(t, item.Unread, "got = %s still unread after read-all, want none", ch)
	}
}

func TestMarkAllRead_IsIdempotentAndAnswersAnEmptyArray(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	f.do(t, http.MethodPut, "/users/me/read-all", testUserID, "")

	resp, raw := f.do(t, http.MethodPut, "/users/me/read-all", testUserID, "")

	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.JSONEq(t, `{"data":[]}`, string(raw), "nothing moved: no states, so nothing to publish later")
}

// Un canal cuyo último mensaje es del usuario ya se ve leído: no es cambio.
func TestMarkAllRead_DoesNotTouchChannelsAlreadyShownAsRead(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, testUserID))

	_, raw := f.do(t, http.MethodPut, "/users/me/read-all", testUserID, "")

	assert.JSONEq(t, `{"data":[]}`, string(raw))
	_, saved := f.states.get(testUserID, testChannelID)
	assert.False(t, saved)
}

func TestMarkAllRead_OnlyWritesForTheAuthenticatedUser(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))

	f.do(t, http.MethodPut, "/users/me/read-all", testUserID, "")

	_, mine := f.states.get(testUserID, testChannelID)
	_, theirs := f.states.get(otherUserID, testChannelID)
	assert.True(t, mine)
	assert.False(t, theirs)
}

func TestMarkAllRead_RequiresIdentity(t *testing.T) {
	f := newReadFixture(t)

	resp, _ := f.do(t, http.MethodPut, "/users/me/read-all", "", "")

	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
}

func TestMarkAllRead_StoreErrorIs500(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	f.projection.err = errors.New("projection down")

	resp, raw := f.do(t, http.MethodPut, "/users/me/read-all", testUserID, "")

	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	assert.NotContains(t, string(raw), "projection down")
}

// --- el envío deja leído el canal para su autor -----------------------------

func TestMessageSend_AdvancesTheAuthorsReadStateWhenConfigured(t *testing.T) {
	store := newMemStore()
	states := newMemReadStates()
	handler := transport.NewMessageSendHandler(memberOfTestChannel(), store, bus.NewPublisher(pubsubtest.New()),
		discardLogger(), transport.WithReadStates(states))
	reply := &recordingReplier{}

	handler.HandleMessageSend(context.Background(), reply, testUserID, sendFrame("hola"), testCorrelationID)

	sent := store.all()
	require.Len(t, sent, 1)
	got, ok := states.get(testUserID, testChannelID)
	require.True(t, ok, "what the user writes must not show as unread on their other devices")
	assert.Equal(t, sent[0].ID, got.LastReadMessageID)
	assert.Equal(t, testServerID, got.ServerID)
	assert.True(t, got.LastReadAt.Equal(sent[0].CreatedAt))
}

func TestMessageSend_FailingToAdvanceReadStateDoesNotFailTheSend(t *testing.T) {
	store := newMemStore()
	states := newMemReadStates()
	states.err = errors.New("mongo down")
	memBus := pubsubtest.New()
	handler := transport.NewMessageSendHandler(memberOfTestChannel(), store, bus.NewPublisher(memBus),
		discardLogger(), transport.WithReadStates(states))
	reply := &recordingReplier{}

	handler.HandleMessageSend(context.Background(), reply, testUserID, sendFrame("hola"), testCorrelationID)

	assert.Len(t, reply.acks, 1, "an unread indicator is not worth an error to the sender")
	assert.Empty(t, reply.errors)
	assert.Len(t, memBus.PublishedOf(bus.EventMessageSent), 1, "the message still reaches the other clients")
}

func TestMessageSend_ResendHealsAMissedReadStateAdvance(t *testing.T) {
	store := newMemStore()
	states := newMemReadStates()
	handler := transport.NewMessageSendHandler(memberOfTestChannel(), store, bus.NewPublisher(pubsubtest.New()),
		discardLogger(), transport.WithReadStates(states))
	states.err = errors.New("mongo down")
	handler.HandleMessageSend(context.Background(), &recordingReplier{}, testUserID, sendFrame("hola"), testCorrelationID)
	_, saved := states.get(testUserID, testChannelID)
	require.False(t, saved)
	states.err = nil

	handler.HandleMessageSend(context.Background(), &recordingReplier{}, testUserID, sendFrame("hola"), testCorrelationID)

	_, saved = states.get(testUserID, testChannelID)
	assert.True(t, saved, "a duplicated send is acked with the original and still repairs the read state")
}

func TestMarkRead_WhenItAdvances_TellsTheOtherSessionsWhatWasRead(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	path, body := putRead(testChannelID, msgID(1))

	resp, raw := f.do(t, http.MethodPut, path, testUserID, body)

	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
	got := f.publisher.published()
	require.Len(t, got, 1)
	assert.Equal(t, testUserID, got[0].UserID)
	require.Len(t, got[0].States, 1)
	state := got[0].States[0]
	assert.Equal(t, testChannelID, state.ChannelID)
	assert.Equal(t, testServerID, state.ServerID)
	assert.Equal(t, msgID(1), state.LastReadMessageID)
	assert.True(t, state.LastReadAt.Equal(readBase.Add(time.Minute)),
		"got = %s, want the createdAt of the message: the client orders by it", state.LastReadAt)
}

// El correlationId del PUT tiene que seguir al evento hasta las otras
// instancias: es lo que une los logs de las dos puntas.
func TestMarkRead_PublishesWithTheCorrelationIdOfTheRequest(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	path, body := putRead(testChannelID, msgID(1))
	req, err := http.NewRequest(http.MethodPut, f.srv.URL+path, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("X-User-Id", testUserID)
	req.Header.Set("X-Correlation-Id", "corr-1")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "corr-1", f.publisher.correlationID)
}

// Un pedido viejo o repetido no cambió nada: avisar haría que cada sesión
// procese un frame sin novedades.
func TestMarkRead_WhenNothingAdvanced_PublishesNothing(t *testing.T) {
	f := newReadFixture(t,
		readMsg(1, testChannelID, testServerID, otherUserID),
		readMsg(2, testChannelID, testServerID, otherUserID),
	)
	path, newer := putRead(testChannelID, msgID(2))
	_, older := putRead(testChannelID, msgID(1))
	f.do(t, http.MethodPut, path, testUserID, newer)

	repeated, raw := f.do(t, http.MethodPut, path, testUserID, newer)
	require.Equal(t, http.StatusOK, repeated.StatusCode, string(raw))
	stale, raw := f.do(t, http.MethodPut, path, testUserID, older)
	require.Equal(t, http.StatusOK, stale.StatusCode, string(raw))

	assert.Len(t, f.publisher.published(), 1, "only the first PUT advanced the state")
}

// El estado ya está guardado: el pedido salió bien, y la otra sesión se pone al
// día cuando vuelve a pedir los no leídos.
func TestMarkRead_WhenThePublishFails_AnswersOKAndKeepsTheState(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	f.publisher.err = errors.New("broker down")
	path, body := putRead(testChannelID, msgID(1))

	resp, raw := f.do(t, http.MethodPut, path, testUserID, body)

	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
	assert.NotContains(t, string(raw), "broker down")
	_, saved := f.states.get(testUserID, testChannelID)
	assert.True(t, saved)
}

// Si el cliente corta justo después de que se guardó, el estado ya cambió y sus
// otras sesiones igual tienen que enterarse.
func TestMarkRead_WhenTheClientIsGone_StillPublishesWithALiveContext(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	path, body := putRead(testChannelID, msgID(1))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodPut, path, strings.NewReader(body)).WithContext(ctx)
	req.Header.Set("X-User-Id", testUserID)
	req.SetPathValue("channelId", testChannelID)

	f.handler.MarkRead(httptest.NewRecorder(), req)

	require.Len(t, f.publisher.published(), 1)
	assert.NoError(t, f.publisher.ctxErr, "the publish must not inherit the cancellation of the request")
}

func TestMarkAllRead_PublishesEveryChangedChannelInASingleEvent(t *testing.T) {
	f := newReadFixture(t,
		readMsg(1, testChannelID, testServerID, otherUserID),
		readMsg(2, secondChannel, testServerID, otherUserID),
	)

	resp, raw := f.do(t, http.MethodPut, "/users/me/read-all", testUserID, "")

	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
	got := f.publisher.published()
	require.Len(t, got, 1, "one user action is one event, not one per channel")
	assert.Equal(t, testUserID, got[0].UserID)
	channels := make([]string, len(got[0].States))
	for i, s := range got[0].States {
		channels[i] = s.ChannelID
	}
	assert.ElementsMatch(t, []string{testChannelID, secondChannel}, channels)
}

func TestMarkAllRead_WhenNothingChanged_PublishesNothing(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, testUserID))

	resp, raw := f.do(t, http.MethodPut, "/users/me/read-all", testUserID, "")

	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
	assert.Empty(t, f.publisher.published())
}

func TestMarkAllRead_WhenThePublishFails_AnswersOK(t *testing.T) {
	f := newReadFixture(t, readMsg(1, testChannelID, testServerID, otherUserID))
	f.publisher.err = errors.New("broker down")

	resp, raw := f.do(t, http.MethodPut, "/users/me/read-all", testUserID, "")

	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))
	assert.NotContains(t, string(raw), "broker down")
}
