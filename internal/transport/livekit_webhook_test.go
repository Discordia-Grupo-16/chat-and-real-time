package transport_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/livekit/protocol/auth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

const (
	webhookAPIKey        = "devkey"
	webhookAPISecret     = "secret-de-prueba-con-largo-suficiente"      //nolint:gosec // clave falsa, solo para firmar en los tests
	webhookOtherSecret   = "otro-secret-de-prueba-con-largo-suficiente" //nolint:gosec // clave falsa, solo para probar una firma inválida
	webhookRoomName      = "9f1c0b6e-2a4d-4c1e-9b7a-1d2e3f4a5b6c"
	webhookEventID       = "EV_test123"
	webhookCorrelationID = "5e6f7a8b-9c0d-4e1f-8a2b-3c4d5e6f7a8b"
	webhookPath          = "/webhooks/livekit"
)

var errSyncDown = errors.New("sync down")

// syncCall es una llamada registrada a fakeSyncer.SyncRoom.
type syncCall struct {
	roomName      string
	correlationID string
}

// fakeSyncer es un transport.RoomSyncer que registra las llamadas.
type fakeSyncer struct {
	mu    sync.Mutex
	calls []syncCall
	err   error
}

func (f *fakeSyncer) SyncRoom(_ context.Context, roomName, correlationID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, syncCall{roomName: roomName, correlationID: correlationID})
	return f.err
}

func webhookBody(event string) []byte {
	return []byte(`{"id":"` + webhookEventID + `","event":"` + event + `","room":{"name":"` + webhookRoomName + `"}}`)
}

// webhookToken arma el JWT del header Authorization como lo hace LiveKit: firmado
// con el secret e incluyendo el sha256 del body, en base64.
func webhookToken(t *testing.T, secret string, body []byte) string {
	t.Helper()
	sum := sha256.Sum256(body)
	token, err := auth.NewAccessToken(webhookAPIKey, secret).
		SetSha256(base64.StdEncoding.EncodeToString(sum[:])).
		ToJWT()
	require.NoError(t, err)
	return token
}

type webhookFixture struct {
	syncer *fakeSyncer
	logs   *bytes.Buffer
}

func newWebhookFixture() *webhookFixture {
	return &webhookFixture{syncer: &fakeSyncer{}, logs: &bytes.Buffer{}}
}

func (f *webhookFixture) serve(r *http.Request) *httptest.ResponseRecorder {
	handler := transport.LiveKitWebhook(
		f.syncer,
		auth.NewSimpleKeyProvider(webhookAPIKey, webhookAPISecret),
		slog.New(slog.NewJSONHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, r)
	return rec
}

// signedRequest arma un POST con el body y la firma de secret.
func signedRequest(t *testing.T, secret string, body []byte) *http.Request {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, webhookPath, bytes.NewReader(body))
	r.Header.Set("Content-Type", "application/webhook+json")
	r.Header.Set("Authorization", webhookToken(t, secret, body))
	r.Header.Set("X-Correlation-Id", webhookCorrelationID)
	return r
}

func TestLiveKitWebhook_RoomChangeEventsSyncTheRoom(t *testing.T) {
	t.Parallel()

	for _, event := range []string{
		"participant_joined",
		"participant_left",
		"participant_connection_aborted",
		"room_finished",
	} {
		t.Run(event, func(t *testing.T) {
			t.Parallel()
			f := newWebhookFixture()

			rec := f.serve(signedRequest(t, webhookAPISecret, webhookBody(event)))

			assert.Equal(t, http.StatusOK, rec.Code)
			assert.Equal(t, []syncCall{{roomName: webhookRoomName, correlationID: webhookCorrelationID}}, f.syncer.calls)

			var record map[string]any
			require.NoError(t, json.Unmarshal(bytes.TrimSpace(f.logs.Bytes()), &record), "one log line, at info")
			assert.Equal(t, "INFO", record["level"])
			assert.Equal(t, "livekit webhook processed", record["msg"])
			assert.Equal(t, webhookCorrelationID, record["correlationId"])
			assert.Equal(t, webhookEventID, record["eventId"])
			assert.Equal(t, event, record["event"])
			assert.Equal(t, webhookRoomName, record["roomName"])
		})
	}
}

func TestLiveKitWebhook_IgnoredEventsAnswer200WithoutSyncing(t *testing.T) {
	t.Parallel()

	for _, event := range []string{"track_published", "track_unpublished", "room_started", "egress_started"} {
		t.Run(event, func(t *testing.T) {
			t.Parallel()
			f := newWebhookFixture()

			rec := f.serve(signedRequest(t, webhookAPISecret, webhookBody(event)))

			assert.Equal(t, http.StatusOK, rec.Code)
			assert.Empty(t, f.syncer.calls)

			var record map[string]any
			require.NoError(t, json.Unmarshal(bytes.TrimSpace(f.logs.Bytes()), &record), "one log line, at debug")
			assert.Equal(t, "DEBUG", record["level"], "an ignored event must not show at info")
			assert.Equal(t, "livekit webhook ignored", record["msg"])
			assert.Equal(t, webhookCorrelationID, record["correlationId"])
			assert.Equal(t, event, record["event"])
			assert.Equal(t, webhookRoomName, record["roomName"])
		})
	}
}

func TestLiveKitWebhook_InvalidSignatureAnswers401WithoutSyncing(t *testing.T) {
	t.Parallel()

	body := webhookBody("participant_joined")
	tests := []struct {
		name    string
		request func(t *testing.T) *http.Request
	}{
		{
			name: "without the Authorization header",
			request: func(t *testing.T) *http.Request {
				r := signedRequest(t, webhookAPISecret, body)
				r.Header.Del("Authorization")
				return r
			},
		},
		{
			name: "signed with another secret",
			request: func(t *testing.T) *http.Request {
				return signedRequest(t, webhookOtherSecret, body)
			},
		},
		{
			name: "body altered after signing",
			request: func(t *testing.T) *http.Request {
				altered := strings.Replace(string(body), "participant_joined", "participant_left", 1)
				r := signedRequest(t, webhookAPISecret, []byte(altered))
				r.Header.Set("Authorization", webhookToken(t, webhookAPISecret, body)) // firma del body original
				return r
			},
		},
		{
			name: "garbage in the Authorization header",
			request: func(t *testing.T) *http.Request {
				r := signedRequest(t, webhookAPISecret, body)
				r.Header.Set("Authorization", "no-es-un-jwt")
				return r
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newWebhookFixture()
			r := tt.request(t)
			token := r.Header.Get("Authorization")

			rec := f.serve(r)

			assert.Equal(t, http.StatusUnauthorized, rec.Code)
			assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
			var problemBody map[string]any
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &problemBody))
			assert.EqualValues(t, http.StatusUnauthorized, problemBody["status"])
			assert.Equal(t, webhookPath, problemBody["instance"])
			assert.Empty(t, f.syncer.calls)

			assert.Contains(t, f.logs.String(), `"level":"WARN"`)
			assert.Contains(t, f.logs.String(), webhookCorrelationID)
			if token != "" {
				assert.NotContains(t, f.logs.String(), token, "the token must not be logged")
			}
		})
	}
}

func TestLiveKitWebhook_SyncFailureAnswers500AndLogsIt(t *testing.T) {
	t.Parallel()
	f := newWebhookFixture()
	f.syncer.err = errSyncDown

	rec := f.serve(signedRequest(t, webhookAPISecret, webhookBody("participant_left")))

	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
	assert.NotContains(t, rec.Body.String(), errSyncDown.Error(), "the cause is logged, not shown")

	var record map[string]any
	require.NoError(t, json.Unmarshal(bytes.TrimSpace(f.logs.Bytes()), &record))
	assert.Equal(t, "ERROR", record["level"])
	assert.Equal(t, webhookCorrelationID, record["correlationId"])
	assert.Equal(t, webhookEventID, record["eventId"])
	assert.Equal(t, webhookRoomName, record["roomName"])
}

func TestLiveKitWebhook_WithoutCorrelationIDGeneratesOne(t *testing.T) {
	t.Parallel()
	f := newWebhookFixture()
	r := signedRequest(t, webhookAPISecret, webhookBody("participant_joined"))
	r.Header.Del("X-Correlation-Id")

	rec := f.serve(r)

	assert.Equal(t, http.StatusOK, rec.Code)
	require.Len(t, f.syncer.calls, 1)
	assert.NotEmpty(t, f.syncer.calls[0].correlationID)
}
