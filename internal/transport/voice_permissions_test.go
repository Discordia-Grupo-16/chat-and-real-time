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

const voicePermissionsPath = "/channels/" + voiceChannelID + "/voice-permissions"

// fakeRefresher es un transport.VoicePermissionsRefresher que devuelve el
// estado o el error configurado.
type fakeRefresher struct {
	mu    sync.Mutex
	calls []issueCall
	state domain.VoicePublishState
	err   error
}

func (f *fakeRefresher) RefreshPublishPermission(_ context.Context, userID, channelID, correlationID string) (domain.VoicePublishState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, issueCall{userID: userID, channelID: channelID, correlationID: correlationID})
	return f.state, f.err
}

func serveVoicePermissions(refresher transport.VoicePermissionsRefresher, req *http.Request) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	mux.Handle("PUT /channels/{channelId}/voice-permissions", transport.VoicePermissions(refresher, discardLogger()))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func newVoicePermissionsRequest(headers map[string]string) *http.Request {
	req := httptest.NewRequest(http.MethodPut, voicePermissionsPath, nil)
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	return req
}

func TestVoicePermissions_Success(t *testing.T) {
	t.Parallel()

	until := time.Date(2026, 10, 12, 12, 10, 0, 0, time.FixedZone("ART", -3*60*60))
	tests := []struct {
		name         string
		state        domain.VoicePublishState
		expectedBody string
	}{
		{
			name:         "silenciado: no publica, con la fecha en UTC y lo que falta",
			state:        domain.VoicePublishState{CanPublish: false, MutedUntil: &until, RemainingSeconds: 42},
			expectedBody: `{"data": {"canPublish": false, "mutedUntil": "2026-10-12T15:10:00Z", "remainingSeconds": 42}}`,
		},
		{
			name:         "sin silencio: publica y mutedUntil es null",
			state:        domain.VoicePublishState{CanPublish: true},
			expectedBody: `{"data": {"canPublish": true, "mutedUntil": null, "remainingSeconds": 0}}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			refresher := &fakeRefresher{state: tt.state}

			rec := serveVoicePermissions(refresher, newVoicePermissionsRequest(map[string]string{
				"X-User-Id":        voiceUserID,
				"X-Correlation-Id": voiceCorrelationID,
			}))

			require.Equal(t, http.StatusOK, rec.Code)
			assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
			assert.JSONEq(t, tt.expectedBody, rec.Body.String())
			assert.Equal(t, []issueCall{{
				userID:        voiceUserCanonical,
				channelID:     voiceChannelID,
				correlationID: voiceCorrelationID,
			}}, refresher.calls)
		})
	}
}

func TestVoicePermissions_GeneratesCorrelationIDWhenMissing(t *testing.T) {
	t.Parallel()
	refresher := &fakeRefresher{}

	rec := serveVoicePermissions(refresher, newVoicePermissionsRequest(map[string]string{"X-User-Id": voiceUserID}))

	require.Equal(t, http.StatusOK, rec.Code)
	require.Len(t, refresher.calls, 1)
	_, err := uuid.Parse(refresher.calls[0].correlationID)
	assert.NoError(t, err, "el correlationId generado tiene que ser un UUID")
}

func TestVoicePermissions_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		userID          string
		refresherErr    error
		expectedStatus  int
		expectedTitle   string
		expectRefreshed bool
	}{
		{name: "sin x-user-id", expectedStatus: http.StatusUnauthorized, expectedTitle: "No autenticado"},
		{name: "x-user-id inválido", userID: "no-es-un-uuid", expectedStatus: http.StatusUnauthorized, expectedTitle: "No autenticado"},
		{
			name: "sin permiso", userID: voiceUserID, refresherErr: access.ErrForbidden,
			expectedStatus: http.StatusForbidden, expectedTitle: "Sin permiso para la voz", expectRefreshed: true,
		},
		{
			name: "canal no encontrado", userID: voiceUserID, refresherErr: domain.ErrChannelNotFound,
			expectedStatus: http.StatusNotFound, expectedTitle: "Canal no encontrado", expectRefreshed: true,
		},
		{
			name: "canal que no es de voz", userID: voiceUserID, refresherErr: domain.ErrNotVoiceChannel,
			expectedStatus: http.StatusUnprocessableEntity, expectedTitle: "El canal no es de voz", expectRefreshed: true,
		},
		{
			name: "voz no configurada", userID: voiceUserID, refresherErr: domain.ErrVoiceUnavailable,
			expectedStatus: http.StatusServiceUnavailable, expectedTitle: "La voz no está disponible", expectRefreshed: true,
		},
		{
			name: "error inesperado", userID: voiceUserID, refresherErr: errors.New("mongo down"),
			expectedStatus: http.StatusInternalServerError, expectedTitle: "Error interno", expectRefreshed: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			refresher := &fakeRefresher{err: tt.refresherErr}
			headers := map[string]string{}
			if tt.userID != "" {
				headers["X-User-Id"] = tt.userID
			}

			rec := serveVoicePermissions(refresher, newVoicePermissionsRequest(headers))

			require.Equal(t, tt.expectedStatus, rec.Code)
			assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
			var problem map[string]any
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &problem))
			assert.Len(t, problem, 5)
			assert.Equal(t, "about:blank", problem["type"])
			assert.Equal(t, tt.expectedTitle, problem["title"])
			assert.InDelta(t, float64(tt.expectedStatus), problem["status"], 0)
			assert.NotEmpty(t, problem["detail"])
			assert.Equal(t, voicePermissionsPath, problem["instance"])
			assert.NotContains(t, strings.ToLower(rec.Body.String()), "mongo", "el error técnico no le llega al usuario")
			if tt.expectRefreshed {
				assert.Len(t, refresher.calls, 1)
			} else {
				assert.Empty(t, refresher.calls)
			}
		})
	}
}
