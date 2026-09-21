package domain_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

func TestNewMessage_AssignsUUIDv4AndKeepsClientFields(t *testing.T) {
	in := domain.Message{
		ChannelID:       "6f1c1f0e-0c3a-4d43-9a55-3f5d3c6f9a01",
		AuthorID:        "a3d5f8e2-9b0c-4f4e-b1a7-5d2c8e6f3b44",
		Content:         "hola",
		ClientMessageID: "c1c2c3c4-d1d2-4e3e-8f4f-a5a6b7b8c9c0",
	}

	msg := domain.NewMessage(in, time.Now())

	id, err := uuid.Parse(msg.ID)
	require.NoError(t, err)
	assert.Equal(t, uuid.Version(4), id.Version())
	assert.Equal(t, in.ChannelID, msg.ChannelID)
	assert.Equal(t, in.AuthorID, msg.AuthorID)
	assert.Equal(t, in.Content, msg.Content)
	assert.Equal(t, in.ClientMessageID, msg.ClientMessageID)
}

func TestNewMessage_CreatedAtIsUTCTruncatedToMilliseconds(t *testing.T) {
	buenosAires := time.FixedZone("ART", -3*60*60)
	now := time.Date(2026, 9, 20, 15, 4, 5, 123_456_789, buenosAires)

	msg := domain.NewMessage(domain.Message{}, now)

	assert.Equal(t, time.UTC, msg.CreatedAt.Location())
	assert.Equal(t, time.Date(2026, 9, 20, 18, 4, 5, 123_000_000, time.UTC), msg.CreatedAt,
		"Mongo guarda milisegundos: el createdAt del ack tiene que ser el mismo que se lee de vuelta")
}

func TestNewMessage_EachCallGetsItsOwnID(t *testing.T) {
	a := domain.NewMessage(domain.Message{}, time.Now())
	b := domain.NewMessage(domain.Message{}, time.Now())

	assert.NotEqual(t, a.ID, b.ID)
}
