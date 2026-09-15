package transport

import (
	"context"
	"encoding/json"
	"net/http"
)

// ReadinessChecker reporta si una dependencia está en condiciones de servir
// tráfico. Cada dependencia (Mongo, el broker) implementa la suya.
type ReadinessChecker interface {
	Ready(ctx context.Context) error
}

// Livez responde 200 mientras el proceso pueda contestar HTTP, sin tocar
// ninguna dependencia. Es la señal de "seguís vivo, no me mates" para el
// orquestador: si comprobara Mongo o el broker, una caída ajena reiniciaría
// el proceso en un loop sin necesidad.
func Livez(w http.ResponseWriter, _ *http.Request) {
	writeHealth(w, http.StatusOK, "ok", "")
}

// Readyz responde 200 solo si todos los checkers dados están OK, y 503 con
// el primer error si alguno falla. Es la señal de "podés mandarme tráfico
// real": hoy verifica Mongo; el broker se suma acá cuando exista INF-06.
func Readyz(checkers ...ReadinessChecker) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		for _, c := range checkers {
			if err := c.Ready(ctx); err != nil {
				writeHealth(w, http.StatusServiceUnavailable, "unavailable", err.Error())
				return
			}
		}
		writeHealth(w, http.StatusOK, "ok", "")
	}
}

func writeHealth(w http.ResponseWriter, status int, state, detail string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Status string `json:"status"`
		Error  string `json:"error,omitempty"`
	}{Status: state, Error: detail})
}
