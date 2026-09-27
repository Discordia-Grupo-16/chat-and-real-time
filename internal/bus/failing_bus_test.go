package bus_test

import (
	"context"
	"errors"

	"github.com/Discordia-Grupo-16/pubsub"
)

var errBrokerDown = errors.New("broker down")

// failingBus es un pubsub.Bus cuyo Publish siempre falla.
type failingBus struct{}

func (failingBus) Publish(context.Context, pubsub.Envelope) error { return errBrokerDown }

func (failingBus) Subscribe(context.Context, pubsub.Subscription, pubsub.Handler) error {
	return errBrokerDown
}
