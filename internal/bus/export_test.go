package bus

import (
	"context"
	"log/slog"

	"github.com/Discordia-Grupo-16/pubsub"
)

// SubscribeMessageSentWithMentionEncoder es SubscribeMessageSent con el armado
// del aviso de mención reemplazado, para probar qué pasa si falla.
func SubscribeMessageSentWithMentionEncoder(
	ctx context.Context,
	b pubsub.Bus,
	out MessageFanout,
	logger *slog.Logger,
	encode func(MessageSent) ([]byte, error),
) error {
	spec := pubsub.Subscription{Queue: pubsub.PerInstanceQueue(), BindingKeys: []string{EventMessageSent}}
	return b.Subscribe(ctx, spec, messageSentHandler(out, logger, encode))
}
