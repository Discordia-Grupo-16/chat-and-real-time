// Package livekit adapta el SDK de servidor de LiveKit a los puertos del
// servicio de voz: firma los tokens de acceso a las salas y usa la API de
// salas para sacar participantes (ADR-0005).
package livekit

import (
	"fmt"
	"slices"
	"time"

	"github.com/livekit/protocol/auth"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/voice"
)

// publishableSources es la lista de fuentes que un miembro puede publicar.
// Es la única: la usan el token (Sign) y el permiso que se devuelve en caliente
// (SetPublishPermission), así agregar una fuente acá la agrega en los dos.
var publishableSources = []string{"microphone", "camera"}

// Signer firma tokens de LiveKit que solo permiten unirse a una sala y
// publicar el micrófono y la cámara.
type Signer struct {
	apiKey    string
	apiSecret string
	publicURL string
	ttl       time.Duration
	now       func() time.Time
}

var _ voice.TokenSigner = (*Signer)(nil)

// SignerOption configura un Signer.
type SignerOption func(*Signer)

// WithClock reemplaza el reloj del firmador, para los tests. Default:
// time.Now.
func WithClock(now func() time.Time) SignerOption {
	return func(s *Signer) {
		s.now = now
	}
}

// NewSigner arma un firmador. publicURL es la URL que recibe el cliente para
// conectarse y ttl, la vida de cada token.
func NewSigner(apiKey, apiSecret, publicURL string, ttl time.Duration, opts ...SignerOption) *Signer {
	s := &Signer{
		apiKey:    apiKey,
		apiSecret: apiSecret,
		publicURL: publicURL,
		ttl:       ttl,
		now:       time.Now,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Sign firma un token para que userID se una a roomName. Con canPublish el
// token deja escuchar y publicar las fuentes de publishableSources: ni datos,
// ni otras fuentes, ni cambiar la propia metadata. Sin canPublish (un miembro
// silenciado, SCRUM-71) deja escuchar y nada más: CanPublish va en false y
// CanPublishSources vacío, porque en LiveKit la lista reemplaza a CanPublish
// cuando está presente.
func (s *Signer) Sign(userID, roomName string, canPublish bool) (domain.VoiceToken, error) {
	canSubscribe, canPublishData := true, false
	var sources []string
	if canPublish {
		sources = slices.Clone(publishableSources)
	}
	jwt, err := auth.NewAccessToken(s.apiKey, s.apiSecret).
		SetIdentity(userID).
		SetValidFor(s.ttl).
		SetVideoGrant(&auth.VideoGrant{
			RoomJoin:          true,
			Room:              roomName,
			CanPublish:        &canPublish,
			CanSubscribe:      &canSubscribe,
			CanPublishData:    &canPublishData,
			CanPublishSources: sources,
		}).
		ToJWT()
	if err != nil {
		return domain.VoiceToken{}, fmt.Errorf("livekit: sign token: %w", err)
	}

	return domain.VoiceToken{
		Token:     jwt,
		URL:       s.publicURL,
		RoomName:  roomName,
		ExpiresAt: s.now().UTC().Add(s.ttl),
	}, nil
}
