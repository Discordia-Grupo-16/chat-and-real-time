package transport_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/access"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

const (
	voiceUserID        = "A1B2C3D4-E5F6-4A7B-8C9D-0E1F2A3B4C5D"
	voiceUserCanonical = "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
	voiceChannelID     = "9f1c0b6e-2a4d-4c1e-9b7a-1d2e3f4a5b6c"
	voiceCorrelationID = "5e6f7a8b-9c0d-4e1f-8a2b-3c4d5e6f7a8b"
	voiceTokensPath    = "/channels/" + voiceChannelID + "/voice-tokens"
)

// issueCall es una llamada registrada a fakeIssuer.IssueToken.
type issueCall struct {
	userID        string
	channelID     string
	correlationID string
}

// fakeIssuer es un transport.VoiceTokenIssuer que devuelve un token fijo o
// el error configurado.
type fakeIssuer struct {
	mu    sync.Mutex
	calls []issueCall
	err   error
}

func (f *fakeIssuer) IssueToken(_ context.Context, userID, channelID, correlationID string) (domain.VoiceToken, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, issueCall{userID: userID, channelID: channelID, correlationID: correlationID})
	if f.err != nil {
		return domain.VoiceToken{}, f.err
	}
	return domain.VoiceToken{
		Token:     "jwt",
		URL:       "wss://livekit.test",
		RoomName:  channelID,
		ExpiresAt: time.Date(2026, 10, 12, 12, 10, 0, 0, time.FixedZone("ART", -3*60*60)),
	}, nil
}

// serveVoiceToken manda la request por un mux con el patrón de producción.
func serveVoiceToken(issuer transport.VoiceTokenIssuer, req *http.Request) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	mux.Handle("POST /channels/{channelId}/voice-tokens", transport.VoiceToken(issuer, discardLogger()))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func newVoiceTokenRequest(headers map[string]string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, voiceTokensPath, nil)
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	return req
}

func TestVoiceToken_Success(t *testing.T) {
	t.Parallel()
	issuer := &fakeIssuer{}

	rec := serveVoiceToken(issuer, newVoiceTokenRequest(map[string]string{
		"X-User-Id":        voiceUserID,
		"X-Correlation-Id": voiceCorrelationID,
	}))

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	assert.JSONEq(t, `{"data": {
		"token": "jwt",
		"url": "wss://livekit.test",
		"roomName": "`+voiceChannelID+`",
		"expiresAt": "2026-10-12T15:10:00Z"
	}}`, rec.Body.String())
	assert.Equal(t, []issueCall{{
		userID:        voiceUserCanonical,
		channelID:     voiceChannelID,
		correlationID: voiceCorrelationID,
	}}, issuer.calls)
}

func TestVoiceToken_GeneratesCorrelationIDWhenMissing(t *testing.T) {
	t.Parallel()
	issuer := &fakeIssuer{}

	rec := serveVoiceToken(issuer, newVoiceTokenRequest(map[string]string{"X-User-Id": voiceUserID}))

	require.Equal(t, http.StatusOK, rec.Code)
	require.Len(t, issuer.calls, 1)
	_, err := uuid.Parse(issuer.calls[0].correlationID)
	assert.NoError(t, err, "el correlationId generado tiene que ser un UUID")
}

func TestVoiceToken_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		userID         string
		issuerErr      error
		expectedStatus int
		expectedTitle  string
		expectIssued   bool
	}{
		{name: "sin x-user-id", expectedStatus: http.StatusUnauthorized, expectedTitle: "No autenticado"},
		{name: "x-user-id inválido", userID: "no-es-un-uuid", expectedStatus: http.StatusUnauthorized, expectedTitle: "No autenticado"},
		{
			name: "sin permiso", userID: voiceUserID, issuerErr: access.ErrForbidden,
			expectedStatus: http.StatusForbidden, expectedTitle: "Sin permiso para unirse", expectIssued: true,
		},
		{
			name: "canal no encontrado", userID: voiceUserID, issuerErr: domain.ErrChannelNotFound,
			expectedStatus: http.StatusNotFound, expectedTitle: "Canal no encontrado", expectIssued: true,
		},
		{
			name: "canal que no es de voz", userID: voiceUserID, issuerErr: domain.ErrNotVoiceChannel,
			expectedStatus: http.StatusUnprocessableEntity, expectedTitle: "El canal no es de voz", expectIssued: true,
		},
		{
			name: "voz no configurada", userID: voiceUserID, issuerErr: domain.ErrVoiceUnavailable,
			expectedStatus: http.StatusServiceUnavailable, expectedTitle: "La voz no está disponible", expectIssued: true,
		},
		{
			name: "error inesperado", userID: voiceUserID, issuerErr: errors.New("mongo down"),
			expectedStatus: http.StatusInternalServerError, expectedTitle: "Error interno", expectIssued: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			issuer := &fakeIssuer{err: tt.issuerErr}
			headers := map[string]string{}
			if tt.userID != "" {
				headers["X-User-Id"] = tt.userID
			}

			rec := serveVoiceToken(issuer, newVoiceTokenRequest(headers))

			require.Equal(t, tt.expectedStatus, rec.Code)
			assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
			var problem map[string]any
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &problem))
			assert.Len(t, problem, 5)
			assert.Equal(t, "about:blank", problem["type"])
			assert.Equal(t, tt.expectedTitle, problem["title"])
			assert.InDelta(t, float64(tt.expectedStatus), problem["status"], 0)
			assert.NotEmpty(t, problem["detail"])
			assert.Equal(t, voiceTokensPath, problem["instance"])
			assert.NotContains(t, strings.ToLower(rec.Body.String()), "mongo", "el error técnico no le llega al usuario")
			if tt.expectIssued {
				assert.Len(t, issuer.calls, 1)
			} else {
				assert.Empty(t, issuer.calls)
			}
		})
	}
}
