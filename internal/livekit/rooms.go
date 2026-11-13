package livekit

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/twitchtv/twirp"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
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
//
// RemoveParticipant se llama aunque la actualización no encuentre al
// participante: en LiveKit Cloud también revoca el token de quien ya se fue.
func (a *RoomAdmin) Evict(ctx context.Context, e voice.Eviction) error {
	_, err := a.client.UpdateParticipant(ctx, &livekit.UpdateParticipantRequest{
		Room:       e.RoomName,
		Identity:   e.Identity,
		Attributes: map[string]string{domain.VoiceDisconnectReasonAttribute: string(e.Reason)},
	})
	if err != nil && !isNotFound(err) {
		return fmt.Errorf("livekit: update participant: %w", err)
	}

	_, err = a.client.RemoveParticipant(ctx, &livekit.RoomParticipantIdentity{
		Room:          e.RoomName,
		Identity:      e.Identity,
		RevokeTokenTs: e.RevokeBefore.Unix(),
	})
	if err != nil && !isNotFound(err) {
		return fmt.Errorf("livekit: remove participant: %w", err)
	}
	return nil
}

// DeleteRoom borra la sala y corta a todos sus participantes. Si la sala ya
// no existe, devuelve nil.
func (a *RoomAdmin) DeleteRoom(ctx context.Context, roomName string) error {
	_, err := a.client.DeleteRoom(ctx, &livekit.DeleteRoomRequest{Room: roomName})
	if err != nil && !isNotFound(err) {
		return fmt.Errorf("livekit: delete room: %w", err)
	}
	return nil
}

// ListParticipants devuelve quién está conectado a la sala, ordenado por
// JoinedAt (el empate se desempata por userId, para que el orden sea estable).
// Descarta a los participantes DISCONNECTED: justo después de un
// participant_left la sala puede seguir listando al que se está yendo. Una
// sala que no existe (ya cerró) es una lista vacía.
func (a *RoomAdmin) ListParticipants(ctx context.Context, roomName string) ([]domain.VoiceParticipant, error) {
	res, err := a.client.ListParticipants(ctx, &livekit.ListParticipantsRequest{Room: roomName})
	if isNotFound(err) {
		return []domain.VoiceParticipant{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("livekit: list participants: %w", err)
	}

	participants := make([]domain.VoiceParticipant, 0, len(res.GetParticipants()))
	for _, p := range res.GetParticipants() {
		if p.GetState() == livekit.ParticipantInfo_DISCONNECTED {
			continue
		}
		participants = append(participants, domain.VoiceParticipant{
			UserID:   p.GetIdentity(),
			JoinedAt: time.Unix(p.GetJoinedAt(), 0).UTC(),
		})
	}
	slices.SortFunc(participants, func(x, y domain.VoiceParticipant) int {
		return cmp.Or(x.JoinedAt.Compare(y.JoinedAt), strings.Compare(x.UserID, y.UserID))
	})
	return participants, nil
}

// isNotFound dice si LiveKit respondió que la sala o el participante no
// existen.
func isNotFound(err error) bool {
	twirpErr, ok := errors.AsType[twirp.Error](err)
	return ok && twirpErr.Code() == twirp.NotFound
}
