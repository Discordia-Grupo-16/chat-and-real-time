package bus_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

func TestStart_WithoutServiceName_FailsBeforeConnecting(t *testing.T) {
	t.Setenv("SERVICE_NAME", "")

	client, err := bus.Start(context.Background(), realtime.NewHub(), nil, nil, nil, nil, discardLogger, &bannedWordProjectionRecorder{})

	require.Error(t, err)
	assert.Nil(t, client)
	assert.ErrorIs(t, err, pubsub.ErrInvalidConfig)
}

func TestStart_BrokerUnreachable_ReturnsError(t *testing.T) {
	t.Setenv("SERVICE_NAME", "chat")
	// Puerto 1: nadie escucha, la conexión se rechaza al instante.
	t.Setenv("RABBITMQ_URL", "amqp://127.0.0.1:1/")

	client, err := bus.Start(context.Background(), realtime.NewHub(), nil, nil, nil, nil, discardLogger, &bannedWordProjectionRecorder{})

	require.Error(t, err)
	assert.Nil(t, client)
}

func TestStart_WithoutBannedWordProjection_FailsBeforeConnecting(t *testing.T) {
	t.Setenv("SERVICE_NAME", "chat")
	t.Setenv("RABBITMQ_URL", "amqp://127.0.0.1:1/")

	client, err := bus.Start(context.Background(), realtime.NewHub(), nil, nil, nil, nil, discardLogger, nil)

	require.ErrorContains(t, err, "banned word projection is not configured")
	assert.Nil(t, client)
}
