package transport

import (
	"encoding/json"
	"net/http"
)

// voiceProblem es el cuerpo application/problem+json de los errores del
// endpoint del token de voz. Los textos van en castellano porque el cliente
// los puede mostrar.
type voiceProblem struct {
	Type     string `json:"type"`
	Title    string `json:"title"`
	Status   int    `json:"status"`
	Detail   string `json:"detail"`
	Instance string `json:"instance"`
}

// writeVoiceProblem responde un error con el path de la request como
// instance.
func writeVoiceProblem(w http.ResponseWriter, r *http.Request, status int, title, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(voiceProblem{
		Type:     "about:blank",
		Title:    title,
		Status:   status,
		Detail:   detail,
		Instance: r.URL.Path,
	})
}
