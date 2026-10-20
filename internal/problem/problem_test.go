package problem_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/problem"
)

func TestWrite_SetsContentTypeAndAllFiveFields(t *testing.T) {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/test", nil)

	problem.Write(w, r, http.StatusBadRequest, "Solicitud Incorrecta", "parámetro inválido")

	assert.Equal(t, "application/problem+json", w.Header().Get("Content-Type"))
	assert.Equal(t, http.StatusBadRequest, w.Code)

	var body struct {
		Type     string `json:"type"`
		Title    string `json:"title"`
		Status   int    `json:"status"`
		Detail   string `json:"detail"`
		Instance string `json:"instance"`
	}
	require.NoError(t, json.NewDecoder(w.Body).Decode(&body))
	assert.Equal(t, "about:blank", body.Type)
	assert.Equal(t, "Solicitud Incorrecta", body.Title)
	assert.Equal(t, http.StatusBadRequest, body.Status)
	assert.Equal(t, "parámetro inválido", body.Detail)
	assert.Equal(t, "/test", body.Instance)
}

func TestInternal_UsesFallbackDetailInSpanish(t *testing.T) {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/test", nil)

	problem.Internal(w, r)

	assert.Equal(t, "application/problem+json", w.Header().Get("Content-Type"))
	assert.Equal(t, http.StatusInternalServerError, w.Code)

	var body struct {
		Detail string `json:"detail"`
		Title  string `json:"title"`
	}
	require.NoError(t, json.NewDecoder(w.Body).Decode(&body))
	assert.Equal(t, "Error Interno del Servidor", body.Title)
	assert.Equal(t, "Ocurrió un error inesperado.", body.Detail)
}
