package repository

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	// PresenceInstancesCollection guarda el latido de cada usuario conectado:
	// un documento por usuario e instancia (SCRUM-27).
	PresenceInstancesCollection = "presenceInstances"

	// PresenceCollection guarda el estado de actividad de cada usuario, con
	// _id = userId. No necesita índices además del de _id.
	PresenceCollection = "presence"
)

// presenceInstanceTTL es solo limpieza de lo que dejó una instancia caída. El
// "desconectado" no depende de este borrado, sino de lastSeen: el monitor de
// TTL de Mongo corre cada 60 s y no avisa cuando borra.
const presenceInstanceTTL = 10 * time.Minute

// PresenceInstancesIndexes son el índice único por usuario e instancia, que
// también sirve para buscar por usuario, y el TTL de limpieza.
func PresenceInstancesIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "userId", Value: 1}, {Key: "instanceId", Value: 1}},
			Options: options.Index().SetUnique(true),
		},
		{
			Keys:    bson.D{{Key: "lastSeen", Value: 1}},
			Options: options.Index().SetExpireAfterSeconds(int32(presenceInstanceTTL / time.Second)),
		},
	}
}

type presenceInstanceDoc struct {
	InstanceID string `bson:"instanceId"`
}

// PresenceStore es la presencia sobre MongoDB.
type PresenceStore struct {
	instances *mongo.Collection
}

// NewPresenceStore arma el store sobre db.
func NewPresenceStore(db *mongo.Database) *PresenceStore {
	return &PresenceStore{instances: db.Collection(PresenceInstancesCollection)}
}

// Touch renueva en un solo viaje el latido de los usuarios que instanceID
// tiene conectados. connections es la cantidad de conexiones de cada userId.
func (s *PresenceStore) Touch(ctx context.Context, instanceID string, connections map[string]int, at time.Time) error {
	if len(connections) == 0 {
		return nil
	}
	models := make([]mongo.WriteModel, 0, len(connections))
	for userID, count := range connections {
		models = append(models, mongo.NewUpdateOneModel().
			SetFilter(presenceInstanceFilter(userID, instanceID)).
			SetUpdate(bson.D{{Key: "$set", Value: bson.D{
				{Key: "connections", Value: count},
				{Key: "lastSeen", Value: at.UTC()},
			}}}).
			SetUpsert(true))
	}
	if _, err := s.instances.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(false)); err != nil {
		return fmt.Errorf("touch presence of %d users: %w", len(connections), err)
	}
	return nil
}

// Remove borra el latido de userID en instanceID. Que no exista no es un error.
func (s *PresenceStore) Remove(ctx context.Context, userID, instanceID string) error {
	if _, err := s.instances.DeleteOne(ctx, presenceInstanceFilter(userID, instanceID)); err != nil {
		return fmt.Errorf("remove presence instance: %w", err)
	}
	return nil
}

// ActiveInstances devuelve las instancias donde userID tiene un latido
// posterior a since, ordenadas por id.
func (s *PresenceStore) ActiveInstances(ctx context.Context, userID string, since time.Time) ([]string, error) {
	cursor, err := s.instances.Find(ctx, bson.D{
		{Key: "userId", Value: userID},
		{Key: "lastSeen", Value: bson.D{{Key: "$gt", Value: since.UTC()}}},
	}, options.Find().SetSort(bson.D{{Key: "instanceId", Value: 1}}))
	if err != nil {
		return nil, fmt.Errorf("find active presence instances: %w", err)
	}
	defer func() { _ = cursor.Close(ctx) }()

	var docs []presenceInstanceDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("decode active presence instances: %w", err)
	}
	ids := make([]string, len(docs))
	for i, doc := range docs {
		ids[i] = doc.InstanceID
	}
	return ids, nil
}

func presenceInstanceFilter(userID, instanceID string) bson.D {
	return bson.D{{Key: "userId", Value: userID}, {Key: "instanceId", Value: instanceID}}
}
