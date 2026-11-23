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

// NotificationSettingsCollection guarda las preferencias de notificación: un
// documento por usuario y alcance, servidor o canal (SCRUM-77 y SCRUM-78).
const NotificationSettingsCollection = "notificationSettings"

// NotificationSettingsIndexes son los índices de la colección:
//   - {userId}: el GET de ajustes y el de no leídos piden todos los de un
//     usuario.
//   - {serverId}: borrar los ajustes de un servidor, al salir un usuario o al
//     borrarse el servidor. El ajuste de un canal también lleva su serverId.
//
// Las escrituras van por _id y no necesitan otro.
func NotificationSettingsIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "userId", Value: 1}}},
		{Keys: bson.D{{Key: "serverId", Value: 1}}},
	}
}

// notificationSettingDoc guarda level siempre, también cuando hereda: sin
// omitempty queda como null y el filtro de Put distingue "heredar" de "no
// hay nada guardado".
type notificationSettingDoc struct {
	ID        string    `bson:"_id"`
	UserID    string    `bson:"userId"`
	ScopeType string    `bson:"scopeType"`
	ScopeID   string    `bson:"scopeId"`
	ServerID  string    `bson:"serverId"`
	Level     *string   `bson:"level"`
	Muted     bool      `bson:"muted"`
	UpdatedAt time.Time `bson:"updatedAt"`
}

func notificationSettingID(userID string, scope domain.NotificationScope, scopeID string) string {
	return userID + ":" + string(scope) + ":" + scopeID
}

func (d notificationSettingDoc) toDomain() domain.NotificationSetting {
	var level *domain.NotificationLevel
	if d.Level != nil {
		l := domain.NotificationLevel(*d.Level)
		level = &l
	}
	return domain.NotificationSetting{
		UserID:    d.UserID,
		ScopeType: domain.NotificationScope(d.ScopeType),
		ScopeID:   d.ScopeID,
		ServerID:  d.ServerID,
		Level:     level,
		Muted:     d.Muted,
		UpdatedAt: d.UpdatedAt.UTC(),
	}
}

// levelValue es el nivel como se guarda: el string, o nil (null en Mongo) si
// hereda.
func levelValue(level *domain.NotificationLevel) *string {
	if level == nil {
		return nil
	}
	l := string(*level)
	return &l
}

// normalizedSetting deja el ajuste con la precisión con la que Mongo guarda un
// date. Sin truncar, lo que devuelve Put (nanosegundos) no coincidiría con lo
// que después lee ListByUser (milisegundos).
func normalizedSetting(s domain.NotificationSetting) domain.NotificationSetting {
	s.UpdatedAt = s.UpdatedAt.UTC().Truncate(time.Millisecond)
	return s
}

// NotificationSettingStore persiste las preferencias de notificación de cada
// usuario en Mongo.
type NotificationSettingStore struct {
	coll *mongo.Collection
}

// NewNotificationSettingStore arma el store sobre db.
func NewNotificationSettingStore(db *mongo.Database) *NotificationSettingStore {
	return &NotificationSettingStore{coll: db.Collection(NotificationSettingsCollection)}
}

// Put guarda el ajuste de s.UserID para s.ScopeType y s.ScopeID, reemplazando
// el anterior. Devuelve el ajuste vigente y changed=true si guardó algo
// distinto de lo que había.
//
// changed=false no es un error: es un pedido repetido, y quien llama contesta
// con el ajuste vigente y no publica nada, porque no cambió nada. En ese caso
// el updatedAt devuelto es el del guardado original y no el de s, así el
// cliente no ve avanzar la marca de un ajuste que no cambió.
//
// "Igual" se decide en la consulta y no en Go: el filtro solo coincide con un
// documento que difiere en level o en muted. Leer, comparar y escribir dejaría
// una ventana en la que dos dispositivos que guardan lo mismo publican los dos.
// Si el documento existe y es igual, el filtro no coincide, el upsert intenta
// insertar y choca con el _id: esa clave duplicada es "no cambió". Es el mismo
// truco que ReadStateStore.Advance.
func (s *NotificationSettingStore) Put(ctx context.Context, setting domain.NotificationSetting) (domain.NotificationSetting, bool, error) {
	setting = normalizedSetting(setting)
	id := notificationSettingID(setting.UserID, setting.ScopeType, setting.ScopeID)
	level := levelValue(setting.Level)

	filter := bson.D{
		{Key: "_id", Value: id},
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "level", Value: bson.D{{Key: "$ne", Value: level}}}},
			bson.D{{Key: "muted", Value: bson.D{{Key: "$ne", Value: setting.Muted}}}},
		}},
	}
	update := bson.D{{Key: "$set", Value: bson.D{
		{Key: "userId", Value: setting.UserID},
		{Key: "scopeType", Value: string(setting.ScopeType)},
		{Key: "scopeId", Value: setting.ScopeID},
		{Key: "serverId", Value: setting.ServerID},
		{Key: "level", Value: level},
		{Key: "muted", Value: setting.Muted},
		{Key: "updatedAt", Value: setting.UpdatedAt},
	}}}

	// Dos intentos: si el documento se borra justo entre el choque de clave y la
	// lectura (un DELETE que se cruza), el segundo upsert lo vuelve a crear.
	for attempt := 0; attempt < 2; attempt++ {
		_, err := s.coll.UpdateOne(ctx, filter, update, options.UpdateOne().SetUpsert(true))
		if err == nil {
			return setting, true, nil
		}
		if !mongo.IsDuplicateKeyError(err) {
			return domain.NotificationSetting{}, false, fmt.Errorf("put notification setting: %w", err)
		}

		var current notificationSettingDoc
		err = s.coll.FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&current)
		if err == nil {
			return current.toDomain(), false, nil
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return domain.NotificationSetting{}, false, fmt.Errorf("find current notification setting: %w", err)
		}
	}
	return domain.NotificationSetting{}, false, errors.New("put notification setting: the document kept disappearing between the write and the read")
}

// Delete borra el ajuste de userID para el alcance dado y devuelve el que
// había, con deleted=true. Si no había ninguno devuelve deleted=false: volver
// al valor por defecto de algo que ya lo tenía no es un error ni cambia nada.
func (s *NotificationSettingStore) Delete(
	ctx context.Context, userID string, scope domain.NotificationScope, scopeID string,
) (domain.NotificationSetting, bool, error) {
	var doc notificationSettingDoc
	err := s.coll.FindOneAndDelete(ctx, bson.D{{Key: "_id", Value: notificationSettingID(userID, scope, scopeID)}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.NotificationSetting{}, false, nil
	}
	if err != nil {
		return domain.NotificationSetting{}, false, fmt.Errorf("delete notification setting: %w", err)
	}
	return doc.toDomain(), true, nil
}

// ListByUser devuelve todos los ajustes guardados de userID, en cualquier
// orden.
func (s *NotificationSettingStore) ListByUser(ctx context.Context, userID string) ([]domain.NotificationSetting, error) {
	cur, err := s.coll.Find(ctx, bson.D{{Key: "userId", Value: userID}})
	if err != nil {
		return nil, fmt.Errorf("find notification settings: %w", err)
	}
	defer cur.Close(ctx)

	var docs []notificationSettingDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("decode notification settings: %w", err)
	}

	settings := make([]domain.NotificationSetting, len(docs))
	for i, d := range docs {
		settings[i] = d.toDomain()
	}
	return settings, nil
}
