package domain

import "errors"

// Channel es un canal según la proyección local de autorización: la copia
// de chat, alimentada por los eventos de community (SCRUM-137). chat no lee
// la base de community.
type Channel struct {
	ID       string
	ServerID string
	Name     string
	Type     string
}

// MembershipStatus es el estado de un usuario en un servidor. Un miembro que
// se va queda como left en vez de borrarse: si se borrara, un member.joined
// viejo que llega tarde lo volvería a dar de alta.
type MembershipStatus string

const (
	MembershipActive MembershipStatus = "active"
	MembershipLeft   MembershipStatus = "left"
)

// Membership es la relación usuario–servidor según la proyección local.
type Membership struct {
	ServerID string
	UserID   string
	Status   MembershipStatus
}

// ErrChannelNotFound es un canal que no existe en la proyección o que está
// borrado.
var ErrChannelNotFound = errors.New("channel not found")
