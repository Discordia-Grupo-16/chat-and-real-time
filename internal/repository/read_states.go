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

// ReadStatesCollection guarda hasta qué mensaje leyó cada usuario cada canal:
// un documento por usuario y canal (SCRUM-75 y SCRUM-76).
const ReadStatesCollection = "readStates"

// ReadStatesIndexes es el índice que usan ListByUser y AdvanceMany: todos los
// estados de un usuario, que es lo que pide el GET de no leídos y el "marcar
// todo". Las escrituras van por _id y no necesitan otro.
func ReadStatesIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "userId", Value: 1}}},
	}
}

type readStateDoc struct {
	ID                string    `bson:"_id"`
	UserID            string    `bson:"userId"`
	ChannelID         string    `bson:"channelId"`
	ServerID          string    `bson:"serverId"`
	LastReadMessageID string    `bson:"lastReadMessageId"`
	LastReadAt        time.Time `bson:"lastReadAt"`
}

func readStateID(userID, channelID string) string {
	return userID + ":" + channelID
}

func (d readStateDoc) toDomain() domain.ReadState {
	return domain.ReadState{
		UserID:            d.UserID,
		ChannelID:         d.ChannelID,
		ServerID:          d.ServerID,
		LastReadMessageID: d.LastReadMessageID,
		LastReadAt:        d.LastReadAt.UTC(),
	}
}

// normalized deja el estado con la precisión con la que Mongo guarda un date.
// Sin truncar, lo que devuelve Advance (nanosegundos) no coincidiría con lo que
// después lee ListByUser (milisegundos).
func normalized(s domain.ReadState) domain.ReadState {
	s.LastReadAt = s.LastReadAt.UTC().Truncate(time.Millisecond)
	return s
}

// advanceModel arma el filtro y la actualización que mueven el estado hacia
// adelante, y solo hacia adelante: el filtro exige que el guardado sea anterior
// a s en (lastReadAt, lastReadMessageId), el mismo orden que
// domain.ReadState.Advances. Ese chequeo vive en la consulta y no en Go para
// que dos pedidos que se cruzan no se pisen: leer, comparar y escribir dejaría
// una ventana en la que el viejo pisa al nuevo.
func advanceModel(s domain.ReadState) (filter, update bson.D) {
	filter = bson.D{
		{Key: "_id", Value: readStateID(s.UserID, s.ChannelID)},
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "lastReadAt", Value: bson.D{{Key: "$lt", Value: s.LastReadAt}}}},
			bson.D{
				{Key: "lastReadAt", Value: s.LastReadAt},
				{Key: "lastReadMessageId", Value: bson.D{{Key: "$lt", Value: s.LastReadMessageID}}},
			},
		}},
	}
	update = bson.D{{Key: "$set", Value: bson.D{
		{Key: "userId", Value: s.UserID},
		{Key: "channelId", Value: s.ChannelID},
		{Key: "serverId", Value: s.ServerID},
		{Key: "lastReadMessageId", Value: s.LastReadMessageID},
		{Key: "lastReadAt", Value: s.LastReadAt},
	}}}
	return filter, update
}

// ReadStateStore persiste el estado de lectura de cada usuario en Mongo.
type ReadStateStore struct {
	coll *mongo.Collection
}

// NewReadStateStore arma el store sobre db.
func NewReadStateStore(db *mongo.Database) *ReadStateStore {
	return &ReadStateStore{coll: db.Collection(ReadStatesCollection)}
}

// Advance mueve el estado de lectura de state.UserID en state.ChannelID hasta
// state, solo si deja leído más que lo guardado. Devuelve el estado vigente y
// applied=true si lo movió.
//
// applied=false no es un error: es un pedido repetido, o más viejo que otro que
// ya llegó (dos pestañas que marcan a la vez). El estado vigente que se devuelve
// es el más nuevo, que puede ser posterior al pedido; quien llama contesta con
// ese y no publica nada, porque no cambió nada.
//
// Si el documento no existe se crea. Que dos instancias lo creen a la vez
// pasa, y la que pierde puede traer el mensaje más nuevo, así que la clave
// duplicada se reintenta una vez sin upsert antes de darlo por viejo (ver
// applyIfNewer, que tiene el mismo problema).
func (s *ReadStateStore) Advance(ctx context.Context, state domain.ReadState) (domain.ReadState, bool, error) {
	state = normalized(state)
	filter, update := advanceModel(state)

	_, err := s.coll.UpdateOne(ctx, filter, update, options.UpdateOne().SetUpsert(true))
	if err == nil {
		return state, true, nil
	}
	if !mongo.IsDuplicateKeyError(err) {
		return domain.ReadState{}, false, fmt.Errorf("advance read state: %w", err)
	}

	res, err := s.coll.UpdateOne(ctx, filter, update)
	if err != nil {
		return domain.ReadState{}, false, fmt.Errorf("advance read state (retry): %w", err)
	}
	if res.MatchedCount > 0 {
		return state, true, nil
	}

	var current readStateDoc
	err = s.coll.FindOne(ctx, bson.D{{Key: "_id", Value: readStateID(state.UserID, state.ChannelID)}}).Decode(&current)
	if err != nil {
		return domain.ReadState{}, false, fmt.Errorf("find current read state: %w", err)
	}
	return current.toDomain(), false, nil
}

// ListByUser devuelve todos los estados de lectura de userID.
func (s *ReadStateStore) ListByUser(ctx context.Context, userID string) ([]domain.ReadState, error) {
	cur, err := s.coll.Find(ctx, bson.D{{Key: "userId", Value: userID}})
	if err != nil {
		return nil, fmt.Errorf("find read states: %w", err)
	}
	defer cur.Close(ctx)

	var docs []readStateDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("decode read states: %w", err)
	}

	states := make([]domain.ReadState, len(docs))
	for i, d := range docs {
		states[i] = d.toDomain()
	}
	return states, nil
}

// AdvanceMany mueve el estado de userID en cada canal de states, y devuelve los
// que dejaban leído más que lo guardado. Es el "marcar todo como leído".
//
// Lee los estados una vez para saber cuáles cambian y escribe solo esos en un
// BulkWrite, con la misma condición que Advance: así un canal que ya estaba al
// día no genera una escritura, y un avance que se cruza con otro tampoco lo
// retrocede. Si otra escritura se adelanta entre la lectura y el BulkWrite, el
// resultado puede incluir un estado que ya no avanzó; es inofensivo, porque
// quien lo recibe (el cliente) aplica un estado solo si es posterior al que ya
// tiene.
func (s *ReadStateStore) AdvanceMany(
	ctx context.Context, userID string, states []domain.ReadState,
) ([]domain.ReadState, error) {
	current, err := s.ListByUser(ctx, userID)
	if err != nil {
		return nil, err
	}
	saved := make(map[string]domain.ReadState, len(current))
	for _, c := range current {
		saved[c.ChannelID] = c
	}

	var changed []domain.ReadState
	var models []mongo.WriteModel
	for _, st := range states {
		st = normalized(st)
		st.UserID = userID
		if prev, ok := saved[st.ChannelID]; ok && !st.Advances(prev) {
			continue
		}
		filter, update := advanceModel(st)
		models = append(models, mongo.NewUpdateOneModel().SetFilter(filter).SetUpdate(update).SetUpsert(true))
		changed = append(changed, st)
	}
	if len(models) == 0 {
		return nil, nil
	}

	if _, err := s.coll.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(false)); err != nil && !onlyDuplicateKeys(err) {
		return nil, fmt.Errorf("advance read states: %w", err)
	}
	return changed, nil
}

// onlyDuplicateKeys indica si un BulkWrite falló solo porque algún documento ya
// tenía un estado igual o más nuevo (la clave duplicada del upsert con filtro
// que no matchea). Cualquier otro error, o uno de escritura que no sea ese, es
// real. IsDuplicateKeyError no alcanza: devuelve true si *alguno* es duplicado.
func onlyDuplicateKeys(err error) bool {
	var bwe mongo.BulkWriteException
	if !errors.As(err, &bwe) || bwe.WriteConcernError != nil || len(bwe.WriteErrors) == 0 {
		return false
	}
	for _, we := range bwe.WriteErrors {
		if we.Code != 11000 {
			return false
		}
	}
	return true
}
