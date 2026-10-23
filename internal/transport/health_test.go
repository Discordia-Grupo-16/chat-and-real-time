package transport_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
)

type fakeChecker struct {
	err error
}

func (f fakeChecker) Ready(_ context.Context) error {
	return f.err
}

func TestLivez_AlwaysOK(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/livez", nil)
	rec := httptest.NewRecorder()

	transport.Livez(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"status":"ok"}`, rec.Body.String())
}

func TestReadyz_AllHealthy_ReturnsOK(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()

	handler := transport.Readyz(fakeChecker{}, fakeChecker{})
	handler(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"status":"ok"}`, rec.Body.String())
}

func TestReadyz_NoCheckers_ReturnsOK(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()

	handler := transport.Readyz()
	handler(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
}

func TestReadyz_OneUnhealthy_ReturnsServiceUnavailable(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()

	handler := transport.Readyz(fakeChecker{}, fakeChecker{err: errors.New("mongo: no reachable server")})
	handler(rec, req)

	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.JSONEq(t, `{"status":"unavailable","error":"mongo: no reachable server"}`, rec.Body.String())
}

// El cliente del bus es un ReadinessChecker más: si dejara de cumplir la
// interfaz, /readyz volvería a no mirar el broker sin que nada lo avise.
var _ transport.ReadinessChecker = (*pubsub.Client)(nil)

func TestReadyz_BrokerDown_ReturnsServiceUnavailable(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()

	transport.Readyz(fakeChecker{}, fakeChecker{err: pubsub.ErrNotReady}).ServeHTTP(rec, req)

	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
}
