package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// Colecciones de la proyección local de autorización (SCRUM-137,
// PLAN-SPRINT-1 §3.3). channels se consulta solo por _id; memberships
// además por usuario, para la foto de servidores al conectar (ver
// MembershipsIndexes).
const (
	ChannelsCollection    = "channels"
	MembershipsCollection = "memberships"
)

// MembershipsIndexes es el índice que usa ActiveServers: todas las
// membresías activas de un usuario, sin recorrer la colección.
func MembershipsIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "userId", Value: 1}, {Key: "status", Value: 1}}},
	}
}

// ProjectionStore es la proyección local de autorización: la copia de
// canales y membresías que chat arma con los eventos de community.
//
// Cada documento guarda un lastEventAt, y un evento se aplica solo si su
// occurredAt es estrictamente más nuevo (discordia-docs/arquitectura/eventos.md,
// "Idempotencia"). Así un evento repetido no cambia nada, y uno que llega
// fuera de orden no pisa un estado más reciente.
type ProjectionStore struct {
	channels    *mongo.Collection
	memberships *mongo.Collection
}

// NewProjectionStore arma la proyección sobre db.
func NewProjectionStore(db *mongo.Database) *ProjectionStore {
	return &ProjectionStore{
		channels:    db.Collection(ChannelsCollection),
		memberships: db.Collection(MembershipsCollection),
	}
}

type channelDoc struct {
	ID          string     `bson:"_id"`
	ServerID    string     `bson:"serverId"`
	Name        string     `bson:"name"`
	Type        string     `bson:"type"`
	DeletedAt   *time.Time `bson:"deletedAt"`
	LastEventAt time.Time  `bson:"lastEventAt"`
}

// ApplyChannelCreated aplica community.channel.created. Devuelve
// applied=false si el canal ya tenía un evento igual o más nuevo.
func (s *ProjectionStore) ApplyChannelCreated(ctx context.Context, ch domain.Channel, occurredAt time.Time) (bool, error) {
	return applyIfNewer(ctx, s.channels, ch.ID, occurredAt, bson.D{
		{Key: "serverId", Value: ch.ServerID},
		{Key: "name", Value: ch.Name},
		{Key: "type", Value: ch.Type},
		{Key: "deletedAt", Value: nil},
	})
}

// ApplyChannelDeleted aplica community.channel.deleted: el canal queda con
// deletedAt en vez de borrarse, por la misma razón que una membresía queda
// left. Si el deleted llega antes que su created, se crea el documento ya
// borrado y el created, más viejo, se ignora.
func (s *ProjectionStore) ApplyChannelDeleted(ctx context.Context, channelID string, occurredAt time.Time) (bool, error) {
	return applyIfNewer(ctx, s.channels, channelID, occurredAt, bson.D{
		{Key: "deletedAt", Value: occurredAt},
	})
}

// ApplyMembership aplica community.member.joined (status active) y
// community.member.left (status left).
func (s *ProjectionStore) ApplyMembership(ctx context.Context, m domain.Membership, occurredAt time.Time) (bool, error) {
	return applyIfNewer(ctx, s.memberships, membershipID(m.ServerID, m.UserID), occurredAt, bson.D{
		{Key: "serverId", Value: m.ServerID},
		{Key: "userId", Value: m.UserID},
		{Key: "status", Value: string(m.Status)},
	})
}

// Channel devuelve el canal channelID, o domain.ErrChannelNotFound si no
// está en la proyección o está borrado. Un documento sin serverId es un
// canal del que solo llegó el deleted, así que también cuenta como no
// encontrado.
func (s *ProjectionStore) Channel(ctx context.Context, channelID string) (domain.Channel, error) {
	var doc channelDoc
	err := s.channels.FindOne(ctx, bson.D{{Key: "_id", Value: channelID}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Channel{}, domain.ErrChannelNotFound
	}
	if err != nil {
		return domain.Channel{}, fmt.Errorf("find channel: %w", err)
	}
	if doc.DeletedAt != nil || doc.ServerID == "" {
		return domain.Channel{}, domain.ErrChannelNotFound
	}
	return domain.Channel{ID: doc.ID, ServerID: doc.ServerID, Name: doc.Name, Type: doc.Type}, nil
}

// IsActiveMember indica si userID es miembro activo de serverID.
func (s *ProjectionStore) IsActiveMember(ctx context.Context, serverID, userID string) (bool, error) {
	n, err := s.memberships.CountDocuments(ctx, bson.D{
		{Key: "_id", Value: membershipID(serverID, userID)},
		{Key: "status", Value: string(domain.MembershipActive)},
	}, options.Count().SetLimit(1))
	if err != nil {
		return false, fmt.Errorf("find membership: %w", err)
	}
	return n > 0, nil
}

// ActiveServers devuelve los servidores de los que userID es miembro
// activo. Es la foto con la que se suscribe una conexión al abrirse.
func (s *ProjectionStore) ActiveServers(ctx context.Context, userID string) ([]string, error) {
	cursor, err := s.memberships.Find(ctx, bson.D{
		{Key: "userId", Value: userID},
		{Key: "status", Value: string(domain.MembershipActive)},
	}, options.Find().SetProjection(bson.D{{Key: "serverId", Value: 1}}))
	if err != nil {
		return nil, fmt.Errorf("find active servers: %w", err)
	}

	var docs []struct {
		ServerID string `bson:"serverId"`
	}
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("read active servers: %w", err)
	}

	servers := make([]string, 0, len(docs))
	for _, d := range docs {
		servers = append(servers, d.ServerID)
	}
	return servers, nil
}

func membershipID(serverID, userID string) string {
	return serverID + ":" + userID
}

// applyIfNewer hace $set de fields (más lastEventAt) sobre el documento id,
// solo si no existe o si su lastEventAt es anterior a occurredAt. Devuelve
// applied=false cuando el evento es más viejo o igual que el último
// aplicado, que no es un error: es un evento repetido o fuera de orden.
//
// Con el documento ya existente y el filtro sin match, el upsert intenta
// insertar otro con el mismo _id y falla por clave duplicada: esa es la
// señal de evento viejo. Pero la clave duplicada también sale si dos
// instancias hacen upsert del mismo documento nuevo a la vez, y ahí el
// perdedor puede ser el evento más nuevo. Por eso se reintenta una vez sin
// upsert: si el documento que ganó es más viejo, el filtro ahora matchea.
func applyIfNewer(ctx context.Context, coll *mongo.Collection, id string, occurredAt time.Time, fields bson.D) (bool, error) {
	filter := bson.D{
		{Key: "_id", Value: id},
		{Key: "lastEventAt", Value: bson.D{{Key: "$lt", Value: occurredAt}}},
	}
	update := bson.D{{Key: "$set", Value: append(fields, bson.E{Key: "lastEventAt", Value: occurredAt})}}

	_, err := coll.UpdateOne(ctx, filter, update, options.UpdateOne().SetUpsert(true))
	if err == nil {
		return true, nil
	}
	if !mongo.IsDuplicateKeyError(err) {
		return false, fmt.Errorf("apply event to %s %s: %w", coll.Name(), id, err)
	}

	res, err := coll.UpdateOne(ctx, filter, update)
	if err != nil {
		return false, fmt.Errorf("apply event to %s %s: %w", coll.Name(), id, err)
	}
	return res.MatchedCount > 0, nil
}
