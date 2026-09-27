package repository

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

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
