package presence

import "time"

// Status es el estado de actividad que ven los demás (contrato PresenceStatus).
type Status string

// Estados derivados. "Invisible" no es uno: se ve como StatusOffline.
const (
	StatusOnline  Status = "online"
	StatusIdle    Status = "idle"
	StatusDND     Status = "dnd"
	StatusOffline Status = "offline"
)

// Manual es el estado que el usuario fijó a mano. Vacío: automático.
type Manual string

// Valores de Manual (contrato SetPresenceRequest).
const (
	ManualNone      Manual = ""
	ManualDND       Manual = "dnd"
	ManualInvisible Manual = "invisible"
)

// ActiveWindow es cuánto vale un latido: pasado ese tiempo la instancia ya no
// cuenta para el usuario. Son tres latidos perdidos.
const ActiveWindow = 45 * time.Second

// Instance es una instancia con un latido vigente de un usuario.
type Instance struct {
	ID string
	// Idle dice si todas las conexiones del usuario en la instancia avisaron
	// inactividad.
	Idle bool
}

// State es lo que está guardado de un usuario.
type State struct {
	Manual Manual
	// Status es el último estado publicado. Vacío: no hay ninguno, o su evento
	// no se pudo publicar y hay que reintentarlo.
	Status    Status
	UpdatedAt time.Time
}

// Derive calcula el estado de un usuario a partir de lo que fijó a mano y de
// las instancias donde tiene un latido vigente. El manual no se pisa con lo
// automático, y el usuario está ausente solo si lo está en todas.
func Derive(manual Manual, active []Instance) Status {
	if manual == ManualInvisible || len(active) == 0 {
		return StatusOffline
	}
	if manual == ManualDND {
		return StatusDND
	}
	for _, instance := range active {
		if !instance.Idle {
			return StatusOnline
		}
	}
	return StatusIdle
}

// Valid dice si m es uno de los valores guardables.
func (m Manual) Valid() bool {
	switch m {
	case ManualNone, ManualDND, ManualInvisible:
		return true
	}
	return false
}

// Visible dice si s es un estado de alguien que no está desconectado.
func (s Status) Visible() bool {
	return s.Valid() && s != StatusOffline
}

// Valid dice si s es uno de los estados del contrato.
func (s Status) Valid() bool {
	switch s {
	case StatusOnline, StatusIdle, StatusDND, StatusOffline:
		return true
	}
	return false
}
