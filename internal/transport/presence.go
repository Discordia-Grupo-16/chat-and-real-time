package transport

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/presence"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/problem"
)

// PresenceMembers es lo que el snapshot de presencia lee de la proyección
// local. *repository.ProjectionStore la implementa.
type PresenceMembers interface {
	IsActiveMember(ctx context.Context, serverID, userID string) (bool, error)
	ServerMembers(ctx context.Context, serverID string) ([]string, error)
}

// PresenceStates lee el estado guardado. *repository.PresenceStore lo
// implementa.
type PresenceStates interface {
	States(ctx context.Context, userIDs []string) (map[string]presence.State, error)
}

// PresenceSetter fija el estado manual. *presence.Service lo implementa.
type PresenceSetter interface {
	SetManual(ctx context.Context, userID string, manual presence.Manual) error
}

// memberPresenceDTO es MemberPresence del contrato.
type memberPresenceDTO struct {
	UserID    string          `json:"userId"`
	Status    presence.Status `json:"status"`
	UpdatedAt time.Time       `json:"updatedAt"`
}

// ServerPresence atiende GET /servers/{serverId}/presence (SCRUM-27): los
// miembros del servidor que no están desconectados. Es la foto inicial al
// abrir un servidor y la relectura al reconectar: los frames presence que se
// perdieron con el socket caído no vuelven.
//
// Alcanza con ser miembro activo, sin VIEW_CHANNEL, igual que la lista de
// miembros y que la suscripción a avisos por la que llegan los frames.
func ServerPresence(members PresenceMembers, states PresenceStates, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		userID, ok := requestUser(w, r)
		if !ok {
			return
		}
		parsed, err := uuid.Parse(r.PathValue("serverId"))
		if err != nil {
			problem.BadRequest(w, r, "serverId debe ser un UUID válido")
			return
		}
		serverID := parsed.String()
		fail := func(msg string, err error) {
			logger.ErrorContext(r.Context(), msg,
				"correlationId", r.Header.Get("X-Correlation-Id"),
				"serverId", serverID,
				"error", err,
			)
			problem.Internal(w, r)
		}

		member, err := members.IsActiveMember(r.Context(), serverID, userID)
		if err != nil {
			fail("read membership projection failed", err)
			return
		}
		if !member {
			problem.Forbidden(w, r, "no sos miembro de este servidor")
			return
		}

		userIDs, err := members.ServerMembers(r.Context(), serverID)
		if err != nil {
			fail("read server members failed", err)
			return
		}
		saved, err := states.States(r.Context(), userIDs)
		if err != nil {
			fail("read presence states failed", err)
			return
		}

		// Nunca nil: un nil se codificaría como null y el contrato pide un array.
		data := []memberPresenceDTO{}
		for _, id := range userIDs {
			state := saved[id]
			if !state.Status.Visible() {
				continue
			}
			data = append(data, memberPresenceDTO{UserID: id, Status: state.Status, UpdatedAt: state.UpdatedAt.UTC()})
		}
		writeJSON(w, map[string]any{"data": data})
	}
}

// SetPresence atiende PUT /users/me/presence (SCRUM-27, CA3): fija "No
// molestar" o "Invisible", o vuelve al automático con null. `manual` es
// obligatorio: un body sin él no se toma como null.
func SetPresence(setter PresenceSetter, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		userID, ok := requestUser(w, r)
		if !ok {
			return
		}
		manual, ok := decodeManual(w, r)
		if !ok {
			problem.BadRequest(w, r, `el body debe ser un JSON con manual en "dnd", "invisible" o null`)
			return
		}
		if err := setter.SetManual(r.Context(), userID, manual); err != nil {
			logger.ErrorContext(r.Context(), "set manual presence failed",
				"correlationId", r.Header.Get("X-Correlation-Id"),
				"error", err,
			)
			problem.Internal(w, r)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func decodeManual(w http.ResponseWriter, r *http.Request) (presence.Manual, bool) {
	var body map[string]json.RawMessage
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxReadBody)).Decode(&body); err != nil {
		return "", false
	}
	raw, present := body["manual"]
	if !present {
		return "", false
	}
	var value *string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", false
	}
	if value == nil {
		return presence.ManualNone, true
	}
	// "" es la forma guardada del automático, no un valor del contrato.
	manual := presence.Manual(*value)
	return manual, manual != presence.ManualNone && manual.Valid()
}
