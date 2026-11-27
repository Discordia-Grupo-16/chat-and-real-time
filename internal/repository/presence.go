package repository

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/presence"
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
	UserID     string `bson:"userId"`
	InstanceID string `bson:"instanceId"`
	Idle       bool   `bson:"idle"`
}

type presenceDoc struct {
	UserID    string          `bson:"_id"`
	Manual    presence.Manual `bson:"manual"`
	Status    presence.Status `bson:"status"`
	UpdatedAt time.Time       `bson:"updatedAt"`
}

// PresenceStore es la presencia sobre MongoDB.
type PresenceStore struct {
	instances *mongo.Collection
	states    *mongo.Collection
}

// NewPresenceStore arma el store sobre db.
func NewPresenceStore(db *mongo.Database) *PresenceStore {
	return &PresenceStore{
		instances: db.Collection(PresenceInstancesCollection),
		states:    db.Collection(PresenceCollection),
	}
}

// Touch renueva en un solo viaje el latido de los usuarios que instanceID
// tiene conectados. connections es la cantidad de conexiones de cada userId, e
// idle, los que tienen todas esas conexiones inactivas.
func (s *PresenceStore) Touch(ctx context.Context, instanceID string, connections map[string]int, idle map[string]bool, at time.Time) error {
	if len(connections) == 0 {
		return nil
	}
	models := make([]mongo.WriteModel, 0, len(connections))
	for userID, count := range connections {
		models = append(models, mongo.NewUpdateOneModel().
			SetFilter(presenceInstanceFilter(userID, instanceID)).
			SetUpdate(bson.D{{Key: "$set", Value: bson.D{
				{Key: "connections", Value: count},
				{Key: "idle", Value: idle[userID]},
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

// ActiveInstances devuelve, por usuario, las instancias con un latido
// posterior a since, ordenadas por id. Un usuario sin ninguna no aparece.
func (s *PresenceStore) ActiveInstances(ctx context.Context, userIDs []string, since time.Time) (map[string][]presence.Instance, error) {
	cursor, err := s.instances.Find(ctx, bson.D{
		{Key: "userId", Value: bson.D{{Key: "$in", Value: userIDs}}},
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
	active := make(map[string][]presence.Instance, len(docs))
	for _, doc := range docs {
		active[doc.UserID] = append(active[doc.UserID], presence.Instance{ID: doc.InstanceID, Idle: doc.Idle})
	}
	return active, nil
}

// States devuelve lo guardado de cada usuario. Sin documento, no aparece.
func (s *PresenceStore) States(ctx context.Context, userIDs []string) (map[string]presence.State, error) {
	docs, err := s.findStates(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: userIDs}}}})
	if err != nil {
		return nil, err
	}
	states := make(map[string]presence.State, len(docs))
	for _, doc := range docs {
		states[doc.UserID] = presence.State{Manual: doc.Manual, Status: doc.Status, UpdatedAt: doc.UpdatedAt}
	}
	return states, nil
}

// SetStatus guarda status solo si es distinto del guardado y dice si cambió.
// Es un compare-and-set: de dos instancias que pasan a la vez al mismo estado,
// una sola recibe true. Un usuario sin documento ya está desconectado, así que
// pasarlo a offline no lo crea.
func (s *PresenceStore) SetStatus(ctx context.Context, userID string, status presence.Status, at time.Time) (bool, error) {
	result, err := s.states.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: userID}, {Key: "status", Value: bson.D{{Key: "$ne", Value: status}}}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: status}, {Key: "updatedAt", Value: at.UTC()}}}},
		options.UpdateOne().SetUpsert(status != presence.StatusOffline))
	// El upsert choca con el _id cuando el documento ya tiene ese estado.
	if mongo.IsDuplicateKeyError(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("set presence status: %w", err)
	}
	return result.ModifiedCount+result.UpsertedCount > 0, nil
}

// SetManual fija el estado manual de userID. El documento nuevo nace como
// desconectado: así, fijarlo sin estar conectado no publica ningún cambio.
func (s *PresenceStore) SetManual(ctx context.Context, userID string, manual presence.Manual, at time.Time) error {
	_, err := s.states.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: userID}},
		bson.D{
			{Key: "$set", Value: bson.D{{Key: "manual", Value: manual}}},
			{Key: "$setOnInsert", Value: bson.D{
				{Key: "status", Value: presence.StatusOffline},
				{Key: "updatedAt", Value: at.UTC()},
			}},
		},
		options.UpdateOne().SetUpsert(true))
	if err != nil {
		return fmt.Errorf("set manual presence: %w", err)
	}
	return nil
}

// Forget vacía el estado que se guardó en at. Si después hubo otro cambio, no
// toca nada.
func (s *PresenceStore) Forget(ctx context.Context, userID string, at time.Time) error {
	_, err := s.states.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: userID}, {Key: "updatedAt", Value: at.UTC()}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: ""}}}})
	if err != nil {
		return fmt.Errorf("forget presence status: %w", err)
	}
	return nil
}

// Visible devuelve los usuarios que no figuran como desconectados, incluidos
// los que quedaron con el estado vacío por Forget.
func (s *PresenceStore) Visible(ctx context.Context) ([]string, error) {
	docs, err := s.findStates(ctx, bson.D{{Key: "status", Value: bson.D{{Key: "$in", Value: bson.A{
		presence.StatusOnline, presence.StatusIdle, presence.StatusDND, "",
	}}}}})
	if err != nil {
		return nil, err
	}
	ids := make([]string, len(docs))
	for i, doc := range docs {
		ids[i] = doc.UserID
	}
	return ids, nil
}

func (s *PresenceStore) findStates(ctx context.Context, filter bson.D) ([]presenceDoc, error) {
	cursor, err := s.states.Find(ctx, filter)
	if err != nil {
		return nil, fmt.Errorf("find presence states: %w", err)
	}
	defer func() { _ = cursor.Close(ctx) }()

	var docs []presenceDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("decode presence states: %w", err)
	}
	return docs, nil
}

func presenceInstanceFilter(userID, instanceID string) bson.D {
	return bson.D{{Key: "userId", Value: userID}, {Key: "instanceId", Value: instanceID}}
}
