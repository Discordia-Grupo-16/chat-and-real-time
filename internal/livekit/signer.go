// Package livekit adapta el SDK de servidor de LiveKit a los puertos del
// servicio de voz: firma los tokens de acceso a las salas y usa la API de
// salas para sacar participantes (ADR-0005).
package livekit

import (
	"errors"
	"time"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/voice"
)

// errNotImplemented es provisorio, hasta que se implementen los métodos.
var errNotImplemented = errors.New("livekit: not implemented")

// Signer firma tokens de LiveKit que solo permiten unirse a una sala y
// publicar el micrófono.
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

// Sign firma un token para que userID se una a roomName.
func (s *Signer) Sign(_, _ string) (domain.VoiceToken, error) {
	return domain.VoiceToken{}, errNotImplemented
}
