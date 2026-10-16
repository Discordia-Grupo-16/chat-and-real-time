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

// MessageStore persiste mensajes en la colección messages. Alcance mínimo
// del CP1 (PLAN-SPRINT-1 §3.4): insertar y nada más. Leer el historial,
// paginar y editar es SCRUM-46.
type MessageStore struct {
	coll *mongo.Collection
}

// NewMessageStore arma un MessageStore sobre db. Los índices de la colección
// los crea EnsureIndexes al arranque (ver MessagesIndexes).
func NewMessageStore(db *mongo.Database) *MessageStore {
	return &MessageStore{coll: db.Collection(MessagesCollection)}
}

// messageDoc es la forma de un mensaje en Mongo. Va separado de
// domain.Message para que las tags bson no se filtren al dominio.
type messageDoc struct {
	ID              string    `bson:"_id"`
	ChannelID       string    `bson:"channelId"`
	ServerID        string    `bson:"serverId"`
	AuthorID        string    `bson:"authorId"`
	Content         string    `bson:"content"`
	CreatedAt       time.Time `bson:"createdAt"`
	ClientMessageID string    `bson:"clientMessageId"`
}

// Create inserta msg y devuelve created=true. Si ya había un mensaje con el
// mismo {channelId, clientMessageId} —un reenvío del cliente—, no inserta
// nada y devuelve el que ya estaba, con created=false: el índice único es
// cómo se implementa la idempotencia del reenvío, y el caller le contesta
// al cliente con el ack del original en vez de con un error.
func (s *MessageStore) Create(ctx context.Context, msg domain.Message) (stored domain.Message, created bool, err error) {
	_, err = s.coll.InsertOne(ctx, messageDoc{
		ID:              msg.ID,
		ChannelID:       msg.ChannelID,
		ServerID:        msg.ServerID,
		AuthorID:        msg.AuthorID,
		Content:         msg.Content,
		CreatedAt:       msg.CreatedAt,
		ClientMessageID: msg.ClientMessageID,
	})
	if err == nil {
		return msg, true, nil
	}
	if !mongo.IsDuplicateKeyError(err) {
		return domain.Message{}, false, fmt.Errorf("insert message: %w", err)
	}

	// Un choque de _id (UUID v4) también entra por acá. Es prácticamente
	// imposible, pero si pasa el FindOne no encuentra nada, el envío se
	// rechaza con error y el reintento del cliente sale con otro _id.
	var existing messageDoc
	filter := bson.D{
		{Key: "channelId", Value: msg.ChannelID},
		{Key: "clientMessageId", Value: msg.ClientMessageID},
	}
	if err := s.coll.FindOne(ctx, filter).Decode(&existing); err != nil {
		return domain.Message{}, false, fmt.Errorf("find duplicated message: %w", err)
	}

	return domain.Message{
		ID:              existing.ID,
		ChannelID:       existing.ChannelID,
		ServerID:        existing.ServerID,
		AuthorID:        existing.AuthorID,
		Content:         existing.Content,
		CreatedAt:       existing.CreatedAt.UTC(),
		ClientMessageID: existing.ClientMessageID,
	}, false, nil
}

// GetHistory devuelve hasta limit mensajes del canal en orden ascendente
// (más viejo primero). Si beforeID no es nil, trae solo mensajes anteriores
// a ese cursor — es la paginación hacia arriba del historial. hasMore es true
// cuando hay mensajes más viejos que el resultado devuelto.
//
// Sin beforeID: carga inicial del canal (los limit mensajes más recientes).
// Con beforeID: el usuario scrolleó hacia arriba y pide la página anterior.
func (s *MessageStore) GetHistory(ctx context.Context, channelID string, beforeID *string, limit int) ([]domain.Message, bool, error) {
	filter := bson.D{{Key: "channelId", Value: channelID}}

	if beforeID != nil {
		var anchor messageDoc
		if err := s.coll.FindOne(ctx, bson.D{
			{Key: "_id", Value: *beforeID},
			{Key: "channelId", Value: channelID},
		}).Decode(&anchor); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return nil, false, domain.ErrBeforeAnchorNotFound
			}
			return nil, false, fmt.Errorf("find before anchor: %w", err)
		}
		filter = append(filter, bson.E{Key: "$or", Value: bson.A{
			bson.D{{Key: "createdAt", Value: bson.D{{Key: "$lt", Value: anchor.CreatedAt}}}},
			bson.D{
				{Key: "createdAt", Value: anchor.CreatedAt},
				{Key: "_id", Value: bson.D{{Key: "$lt", Value: anchor.ID}}},
			},
		}})
	}

	// Pedimos limit+1 para saber si hay más sin hacer un Count aparte.
	opts := options.Find().
		SetSort(bson.D{{Key: "createdAt", Value: -1}, {Key: "_id", Value: -1}}).
		SetLimit(int64(limit + 1))

	cur, err := s.coll.Find(ctx, filter, opts)
	if err != nil {
		return nil, false, fmt.Errorf("find history: %w", err)
	}
	defer cur.Close(ctx)

	var docs []messageDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, false, fmt.Errorf("decode history: %w", err)
	}

	hasMore := len(docs) > limit
	if hasMore {
		docs = docs[:limit]
	}

	// La query trajo los más recientes primero; los invertimos para que el
	// caller reciba orden ascendente (más viejo primero), igual que en el chat.
	for i, j := 0, len(docs)-1; i < j; i, j = i+1, j-1 {
		docs[i], docs[j] = docs[j], docs[i]
	}

	msgs := make([]domain.Message, len(docs))
	for i, d := range docs {
		msgs[i] = toMessage(d)
	}
	return msgs, hasMore, nil
}

// GetAfter devuelve los mensajes del canal posteriores al mensaje con afterID,
// en orden ascendente, y hasMore=true si hay más mensajes disponibles después
// de los devueltos. Lo usa el cliente al reconectar: manda el último messageId
// que recibió y recupera lo que se perdió durante la desconexión.
// Si afterID no existe en el canal, devuelve domain.ErrAfterAnchorNotFound.
func (s *MessageStore) GetAfter(ctx context.Context, channelID, afterID string) ([]domain.Message, bool, error) {
	var anchor messageDoc
	err := s.coll.FindOne(ctx, bson.D{
		{Key: "_id", Value: afterID},
		{Key: "channelId", Value: channelID},
	}).Decode(&anchor)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, false, domain.ErrAfterAnchorNotFound
		}
		return nil, false, fmt.Errorf("find after anchor: %w", err)
	}

	filter := bson.D{
		{Key: "channelId", Value: channelID},
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "createdAt", Value: bson.D{{Key: "$gt", Value: anchor.CreatedAt}}}},
			bson.D{
				{Key: "createdAt", Value: anchor.CreatedAt},
				{Key: "_id", Value: bson.D{{Key: "$gt", Value: anchor.ID}}},
			},
		}},
	}

	const afterLimit = 200
	opts := options.Find().
		SetSort(bson.D{{Key: "createdAt", Value: 1}, {Key: "_id", Value: 1}}).
		SetLimit(int64(afterLimit + 1))

	cur, err := s.coll.Find(ctx, filter, opts)
	if err != nil {
		return nil, false, fmt.Errorf("find after: %w", err)
	}
	defer cur.Close(ctx)

	var docs []messageDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, false, fmt.Errorf("decode after: %w", err)
	}

	hasMore := len(docs) > afterLimit
	if hasMore {
		docs = docs[:afterLimit]
	}

	msgs := make([]domain.Message, len(docs))
	for i, d := range docs {
		msgs[i] = toMessage(d)
	}
	return msgs, hasMore, nil
}

func toMessage(d messageDoc) domain.Message {
	return domain.Message{
		ID:              d.ID,
		ChannelID:       d.ChannelID,
		ServerID:        d.ServerID,
		AuthorID:        d.AuthorID,
		Content:         d.Content,
		CreatedAt:       d.CreatedAt.UTC(),
		ClientMessageID: d.ClientMessageID,
	}
}
