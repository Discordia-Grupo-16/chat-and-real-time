package livekit

import (
	"testing"
	"time"

	"github.com/livekit/protocol/auth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testAPIKey    = "devkey"
	testAPISecret = "secret-de-prueba-con-largo-suficiente" //nolint:gosec // clave falsa, solo para firmar en los tests
	testPublicURL = "wss://discordia.livekit.test"
	testUserID    = "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
	testRoomName  = "9f1c0b6e-2a4d-4c1e-9b7a-1d2e3f4a5b6c"
)

var fixedNow = time.Date(2026, 10, 12, 12, 0, 0, 0, time.UTC)

func TestSigner_Sign(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		ttl  time.Duration
	}{
		{name: "ttl de diez minutos", ttl: 10 * time.Minute},
		{name: "ttl de un minuto", ttl: time.Minute},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			signer := NewSigner(testAPIKey, testAPISecret, testPublicURL, tt.ttl,
				WithClock(func() time.Time { return fixedNow }))

			token, err := signer.Sign(testUserID, testRoomName, true)

			require.NoError(t, err)
			assert.Equal(t, testPublicURL, token.URL)
			assert.Equal(t, testRoomName, token.RoomName)
			assert.Equal(t, fixedNow.Add(tt.ttl), token.ExpiresAt)

			verifier, err := auth.ParseAPIToken(token.Token)
			require.NoError(t, err)
			assert.Equal(t, testAPIKey, verifier.APIKey())
			claims, grants, err := verifier.Verify(testAPISecret)
			require.NoError(t, err)

			assert.Equal(t, testUserID, claims.Subject)
			assert.WithinDuration(t, time.Now().Add(tt.ttl), claims.ExpiresAt.Time, 5*time.Second)

			video := grants.Video
			require.NotNil(t, video)
			assert.Equal(t, testRoomName, video.Room)
			assert.True(t, video.RoomJoin)
			require.NotNil(t, video.CanSubscribe)
			assert.True(t, *video.CanSubscribe)
			require.NotNil(t, video.CanPublish)
			assert.True(t, *video.CanPublish)
			assert.Equal(t, []string{"microphone", "camera"}, video.CanPublishSources)
			require.NotNil(t, video.CanPublishData, "canPublishData tiene que ir en false explícito")
			assert.False(t, *video.CanPublishData)
			assert.Nil(t, video.CanUpdateOwnMetadata)
			assert.False(t, video.RoomAdmin)
			assert.False(t, video.RoomCreate)
		})
	}
}

// Un miembro silenciado (SCRUM-71) recibe un token que deja unirse y escuchar y
// nada más: CanPublish en false explícito y CanPublishSources vacío (N9).
// Tampoco le deja publicar la cámara (SCRUM-59, C1): la lista vacía las cubre todas.
func TestSigner_SignWithoutPublishing(t *testing.T) {
	t.Parallel()
	signer := NewSigner(testAPIKey, testAPISecret, testPublicURL, time.Minute)

	token, err := signer.Sign(testUserID, testRoomName, false)

	require.NoError(t, err)
	verifier, err := auth.ParseAPIToken(token.Token)
	require.NoError(t, err)
	_, grants, err := verifier.Verify(testAPISecret)
	require.NoError(t, err)

	video := grants.Video
	require.NotNil(t, video)
	assert.Equal(t, testRoomName, video.Room)
	assert.True(t, video.RoomJoin)
	require.NotNil(t, video.CanSubscribe)
	assert.True(t, *video.CanSubscribe, "el silenciado escucha")
	require.NotNil(t, video.CanPublish)
	assert.False(t, *video.CanPublish)
	assert.Empty(t, video.CanPublishSources, "la lista reemplazaría a CanPublish si estuviera presente")
	require.NotNil(t, video.CanPublishData)
	assert.False(t, *video.CanPublishData)
}

func TestSigner_SignRejectsAnotherSecret(t *testing.T) {
	t.Parallel()
	signer := NewSigner(testAPIKey, testAPISecret, testPublicURL, time.Minute)

	token, err := signer.Sign(testUserID, testRoomName, true)
	require.NoError(t, err)

	verifier, err := auth.ParseAPIToken(token.Token)
	require.NoError(t, err)
	_, _, err = verifier.Verify("otro-secreto-con-largo-suficiente")
	assert.Error(t, err)
}
