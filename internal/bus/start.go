package bus

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Discordia-Grupo-16/pubsub"
)

// Start conecta al broker con la configuración del entorno (SERVICE_NAME,
// RABBITMQ_URL, ver README) y deja corriendo los dos consumers de chat: el
// de chat.message.sent de esta instancia (cola por instancia, fan-out a out)
// y el de los eventos de community que alimentan proj (cola compartida).
// Falla si el broker no está disponible: un servicio de tiempo real que
// arranca sin bus no entrega nada, y conviene enterarse al arrancar y no con
// el primer mensaje.
//
// Devuelve el cliente para que el caller lo cierre en el shutdown y para
// armar el Publisher sobre él.
func Start(ctx context.Context, out Broadcaster, proj AuthorizationProjection, logger *slog.Logger) (*pubsub.Client, error) {
	cfg, err := pubsub.LoadConfig()
	if err != nil {
		return nil, fmt.Errorf("load pubsub config: %w", err)
	}

	client, err := pubsub.Connect(ctx, cfg, pubsub.WithLogger(logger))
	if err != nil {
		return nil, fmt.Errorf("connect to bus: %w", err)
	}

	if err := SubscribeMessageSent(ctx, client, out, logger); err != nil {
		_ = client.Close()
		return nil, err
	}
	if err := SubscribeCommunityProjection(ctx, client, CommunityProjectionQueue(cfg.ServiceName), proj, logger); err != nil {
		_ = client.Close()
		return nil, err
	}

	logger.Info("bus ready", "exchange", cfg.Exchange)
	return client, nil
}
