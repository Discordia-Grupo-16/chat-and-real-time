package livekit

import (
	"context"

	lksdk "github.com/livekit/server-sdk-go/v2"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/voice"
)

// RoomAdmin usa la API de salas de LiveKit. Cada llamada respeta el ctx que
// recibe, así el llamador decide el timeout.
type RoomAdmin struct {
	client *lksdk.RoomServiceClient
}

var _ voice.RoomAdmin = (*RoomAdmin)(nil)

// NewRoomAdmin arma el cliente de la API de salas. apiURL puede ser la URL
// wss:// o https:// de LiveKit.
func NewRoomAdmin(apiURL, apiKey, apiSecret string) *RoomAdmin {
	return &RoomAdmin{client: lksdk.NewRoomServiceClient(apiURL, apiKey, apiSecret)}
}

// Evict escribe el motivo en el atributo del participante y después lo saca
// de la sala, revocando sus tokens anteriores a e.RevokeBefore. Si el
// participante o la sala ya no existen, devuelve nil.
func (a *RoomAdmin) Evict(_ context.Context, _ voice.Eviction) error {
	return errNotImplemented
}

// DeleteRoom borra la sala y corta a todos sus participantes. Si la sala ya
// no existe, devuelve nil.
func (a *RoomAdmin) DeleteRoom(_ context.Context, _ string) error {
	return errNotImplemented
}
