package bus

import (
	"context"
	"fmt"

	"github.com/Discordia-Grupo-16/pubsub"
)

// Publisher publica los eventos de chat al bus.
type Publisher struct {
	bus pubsub.Bus
}

// NewPublisher arma un Publisher sobre bus.
func NewPublisher(bus pubsub.Bus) *Publisher {
	return &Publisher{bus: bus}
}

// PublishMessageSent publica chat.message.sent. correlationID identifica el
// message.send que originó el evento: lo genera Conn por cada frame (el
// gateway copia frames sin interpretarlos, así que no puede inyectarlo por
// mensaje) y viaja en el envelope hasta las otras instancias, que lo
// loguean al consumir. Vacío hace que pubsub genere uno nuevo, lo que corta
// esa trazabilidad, así que solo debería pasar en tests.
//
// El mensaje tiene que estar persistido antes de llamar acá: si Mongo falla
// no se publica nada (PLAN-SPRINT-1 §3.4).
func (p *Publisher) PublishMessageSent(ctx context.Context, msg MessageSent, correlationID string) error {
	var opts []pubsub.EnvelopeOption
	if correlationID != "" {
		opts = append(opts, pubsub.WithCorrelationID(correlationID))
	}
	// occurredAt es cuándo se creó el mensaje, no cuándo lo publicamos: es
	// lo que ordena los eventos del lado de los consumers.
	if !msg.CreatedAt.IsZero() {
		opts = append(opts, pubsub.WithOccurredAt(msg.CreatedAt))
	}

	event, err := pubsub.NewEnvelope(EventMessageSent, Producer, msg, opts...)
	if err != nil {
		return fmt.Errorf("build %s: %w", EventMessageSent, err)
	}
	if err := p.bus.Publish(ctx, event); err != nil {
		return fmt.Errorf("publish %s: %w", EventMessageSent, err)
	}
	return nil
}

// PublishMessageUpdated publica chat.message.updated. La edición ya tiene que
// estar guardada en Mongo: el evento solo cuenta lo que la base ya sabe.
// correlationID es el del PATCH que lo originó.
func (p *Publisher) PublishMessageUpdated(ctx context.Context, msg MessageUpdated, correlationID string) error {
	var opts []pubsub.EnvelopeOption
	if correlationID != "" {
		opts = append(opts, pubsub.WithCorrelationID(correlationID))
	}
	// occurredAt es cuándo se editó, no cuándo se publica.
	if !msg.EditedAt.IsZero() {
		opts = append(opts, pubsub.WithOccurredAt(msg.EditedAt))
	}

	event, err := pubsub.NewEnvelope(EventMessageUpdated, Producer, msg, opts...)
	if err != nil {
		return fmt.Errorf("build %s: %w", EventMessageUpdated, err)
	}
	if err := p.bus.Publish(ctx, event); err != nil {
		return fmt.Errorf("publish %s: %w", EventMessageUpdated, err)
	}
	return nil
}

// PublishMessageDeleted publica chat.message.deleted. El borrado ya tiene que
// estar guardado en Mongo. correlationID es el del DELETE que lo originó.
func (p *Publisher) PublishMessageDeleted(ctx context.Context, msg MessageDeleted, correlationID string) error {
	var opts []pubsub.EnvelopeOption
	if correlationID != "" {
		opts = append(opts, pubsub.WithCorrelationID(correlationID))
	}
	// occurredAt es cuándo se borró, no cuándo se publica.
	if !msg.DeletedAt.IsZero() {
		opts = append(opts, pubsub.WithOccurredAt(msg.DeletedAt))
	}

	event, err := pubsub.NewEnvelope(EventMessageDeleted, Producer, msg, opts...)
	if err != nil {
		return fmt.Errorf("build %s: %w", EventMessageDeleted, err)
	}
	if err := p.bus.Publish(ctx, event); err != nil {
		return fmt.Errorf("publish %s: %w", EventMessageDeleted, err)
	}
	return nil
}

// PublishMessageReactionsUpdated publica chat.message.reactions-updated. El
// cambio ya tiene que estar guardado en Mongo. correlationID es el del PUT o el
// DELETE que lo originó.
//
// occurredAt queda en el momento de publicar: el orden entre cambios lo da
// reactionsVersion, no la fecha, porque dos reacciones en el mismo milisegundo
// empatarían.
func (p *Publisher) PublishMessageReactionsUpdated(ctx context.Context, update MessageReactionsUpdated, correlationID string) error {
	var opts []pubsub.EnvelopeOption
	if correlationID != "" {
		opts = append(opts, pubsub.WithCorrelationID(correlationID))
	}

	event, err := pubsub.NewEnvelope(EventMessageReactionsUpdated, Producer, update, opts...)
	if err != nil {
		return fmt.Errorf("build %s: %w", EventMessageReactionsUpdated, err)
	}
	if err := p.bus.Publish(ctx, event); err != nil {
		return fmt.Errorf("publish %s: %w", EventMessageReactionsUpdated, err)
	}
	return nil
}

// PublishReadStateUpdated publica chat.read-state.updated. El estado ya tiene
// que estar guardado: el evento solo les cuenta a las otras sesiones del
// usuario lo que Mongo ya sabe. correlationID es el del PUT que lo originó.
func (p *Publisher) PublishReadStateUpdated(ctx context.Context, update ReadStateUpdated, correlationID string) error {
	var opts []pubsub.EnvelopeOption
	if correlationID != "" {
		opts = append(opts, pubsub.WithCorrelationID(correlationID))
	}

	event, err := pubsub.NewEnvelope(EventReadStateUpdated, Producer, update, opts...)
	if err != nil {
		return fmt.Errorf("build %s: %w", EventReadStateUpdated, err)
	}
	if err := p.bus.Publish(ctx, event); err != nil {
		return fmt.Errorf("publish %s: %w", EventReadStateUpdated, err)
	}
	return nil
}

// PublishNotificationSettingsUpdated publica chat.notification-settings.updated.
// El ajuste ya tiene que estar guardado: el evento solo les cuenta a las otras
// sesiones del usuario lo que Mongo ya sabe. correlationID es el del pedido que
// lo originó.
func (p *Publisher) PublishNotificationSettingsUpdated(ctx context.Context, update NotificationSettingsUpdated, correlationID string) error {
	var opts []pubsub.EnvelopeOption
	if correlationID != "" {
		opts = append(opts, pubsub.WithCorrelationID(correlationID))
	}

	event, err := pubsub.NewEnvelope(EventNotificationSettingsUpdated, Producer, update, opts...)
	if err != nil {
		return fmt.Errorf("build %s: %w", EventNotificationSettingsUpdated, err)
	}
	if err := p.bus.Publish(ctx, event); err != nil {
		return fmt.Errorf("publish %s: %w", EventNotificationSettingsUpdated, err)
	}
	return nil
}
