// Package problem renders RFC 7807 problem detail responses.
package problem

import (
	"encoding/json"
	"net/http"
)

const contentType = "application/problem+json"

type details struct {
	Type     string `json:"type"`
	Title    string `json:"title"`
	Status   int    `json:"status"`
	Detail   string `json:"detail"`
	Instance string `json:"instance"`
}

func Write(w http.ResponseWriter, r *http.Request, status int, title, detail string) {
	d := details{Type: "about:blank", Title: title, Status: status, Detail: detail, Instance: r.URL.Path}
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(d)
}

func BadRequest(w http.ResponseWriter, r *http.Request, detail string) {
	Write(w, r, http.StatusBadRequest, "Solicitud Incorrecta", detail)
}
func Unauthorized(w http.ResponseWriter, r *http.Request, detail string) {
	Write(w, r, http.StatusUnauthorized, "No Autorizado", detail)
}
func Forbidden(w http.ResponseWriter, r *http.Request, detail string) {
	Write(w, r, http.StatusForbidden, "Prohibido", detail)
}
func NotFound(w http.ResponseWriter, r *http.Request, detail string) {
	Write(w, r, http.StatusNotFound, "No Encontrado", detail)
}
func Internal(w http.ResponseWriter, r *http.Request) {
	Write(w, r, http.StatusInternalServerError, "Error Interno del Servidor", "Ocurrió un error inesperado.")
}
