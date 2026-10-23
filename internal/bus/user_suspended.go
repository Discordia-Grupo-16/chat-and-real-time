package bus

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/Discordia-Grupo-16/pubsub"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// EventUserSuspended lo publica identity cuando el staff suspende una cuenta
// (SCRUM-81).
const EventUserSuspended = "identity.user.suspended"

// UserSuspended es el `data` de identity.user.suspended (eventos.md, nota 5).
type UserSuspended struct {
	UserID      string `json:"userId"`
	SuspendedBy string `json:"suspendedBy"`
}

// UserCloser es lo que el consumer necesita del hub de esta instancia.
// *realtime.Hub lo implementa.
type UserCloser interface {
	CloseUser(userID string, openedBefore time.Time, code int, reason string) int
}

// SubscribeUserSuspended registra el consumer de la suspensión en una cola
// POR INSTANCIA: los sockets del usuario pueden estar en cualquier instancia,
// así que todas tienen que ver cada suspensión y cerrar los suyos. Con una
// cola compartida lo procesaría una sola, y en local (una instancia) andaría
// perfecto. No bloquea.
//
// Va en su propia cola y no comparte la de chat.message.sent: así no demora
// los broadcasts de mensajes y se prueba solo.
func SubscribeUserSuspended(ctx context.Context, bus pubsub.Bus, users UserCloser, logger *slog.Logger) error {
	spec := pubsub.Subscription{
		Queue:       pubsub.PerInstanceQueue(),
		BindingKeys: []string{EventUserSuspended},
	}
	if err := bus.Subscribe(ctx, spec, userSuspendedHandler(users, logger)); err != nil {
		return fmt.Errorf("subscribe to %s: %w", EventUserSuspended, err)
	}
	return nil
}

func userSuspendedHandler(users UserCloser, logger *slog.Logger) pubsub.Handler {
	return func(_ context.Context, event pubsub.Envelope) error {
		var data UserSuspended
		if err := event.UnmarshalData(&data); err != nil {
			return pubsub.Permanent(err)
		}
		userID, err := canonicalID(event, "userId", data.UserID)
		if err != nil {
			return err
		}

		// Solo cierra las conexiones abiertas antes del occurredAt del evento:
		// uno atrasado o duplicado no corta la sesión de alguien que ya
		// reactivaron y volvió a conectarse (E13). Por eso el handler no
		// guarda estado y es idempotente.
		closed := users.CloseUser(userID, event.OccurredAt,
			realtime.CloseAccountSuspended, realtime.CloseReasonAccountSuspended)

		logger.Info("suspended user connections closed",
			"eventId", event.EventID,
			"correlationId", event.CorrelationID,
			"userId", userID,
			"closed", closed,
		)

		// Siempre nil: no tener sockets de este usuario es el caso normal en
		// N-1 instancias, y reintentar no cambiaría nada (E16).
		return nil
	}
}
