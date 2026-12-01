package repository

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// ForgetMemberNotificationSettings borra los ajustes de notificación de userID
// en serverID: el del servidor y los de sus canales, que también llevan el
// serverId (SCRUM-78). Si vuelve a entrar, arranca con el valor por defecto.
//
// Solo borra si la membresía guardada no está activa. Lo llama el consumidor de
// community.member.left, y el evento puede llegar después de un member.joined
// más nuevo (quien se fue y volvió): en ese caso la membresía está activa y lo
// que el usuario guardó al volver se queda. Se mira la membresía y no si el
// evento se aplicó, para que un fallo del borrado se reintente aunque
// ApplyMembership ya no aplique nada en el reintento.
//
// Una ventana aceptada: si el usuario vuelve a entrar y guarda un ajuste entre
// la lectura de la membresía y el borrado (milisegundos), ese ajuste se pierde.
func (s *ProjectionStore) ForgetMemberNotificationSettings(ctx context.Context, serverID, userID string) error {
	doc, err := s.membership(ctx, serverID, userID)
	if err != nil {
		return err
	}
	if doc.Status == string(domain.MembershipActive) {
		return nil
	}
	if _, err := s.notificationSettings.DeleteMany(ctx, bson.D{
		{Key: "userId", Value: userID},
		{Key: "serverId", Value: serverID},
	}); err != nil {
		return fmt.Errorf("delete notification settings of member: %w", err)
	}
	return nil
}

// ForgetServerNotificationSettings borra los ajustes de notificación de todos
// los usuarios en serverID, los del servidor y los de sus canales. No mira nada
// antes: un servidor borrado no vuelve, y borrar dos veces no hace daño.
func (s *ProjectionStore) ForgetServerNotificationSettings(ctx context.Context, serverID string) error {
	if _, err := s.notificationSettings.DeleteMany(ctx, bson.D{{Key: "serverId", Value: serverID}}); err != nil {
		return fmt.Errorf("delete notification settings of server: %w", err)
	}
	return nil
}

// ForgetChannelNotificationSettings borra los ajustes de notificación de todos
// los usuarios para channelID. No toca el ajuste del servidor ni los de otros
// canales. No mira nada antes, por lo mismo que ForgetServerNotificationSettings.
func (s *ProjectionStore) ForgetChannelNotificationSettings(ctx context.Context, channelID string) error {
	if _, err := s.notificationSettings.DeleteMany(ctx, bson.D{
		{Key: "scopeType", Value: string(domain.ScopeChannel)},
		{Key: "scopeId", Value: channelID},
	}); err != nil {
		return fmt.Errorf("delete notification settings of channel: %w", err)
	}
	return nil
}
