package repository

import (
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// MessagesCollection es el nombre de la colección de mensajes.
const MessagesCollection = "messages"

// MessagesIndexes son los índices de la colección de mensajes:
//   - {channelId, createdAt, _id}: cubre el sort y el cursor (before/after) desde el índice.
//   - {channelId, clientMessageId} único: idempotencia del reenvío.
//   - {serverId}: permite borrar los mensajes de un servidor eliminado.
//
// Nota: EnsureIndexes usa CreateMany, que solo agrega índices nuevos sin eliminar los
// existentes. En bases pre-CP2 puede quedar el índice viejo {channelId, createdAt}
// (redundante y con costo de escritura adicional). Para eliminarlo manualmente:
//
//	db.messages.dropIndex("channelId_1_createdAt_1")
func MessagesIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{
			Keys: bson.D{{Key: "serverId", Value: 1}},
		},
		{
			Keys: bson.D{
				{Key: "channelId", Value: 1},
				{Key: "createdAt", Value: 1},
				{Key: "_id", Value: 1},
			},
		},
		{
			Keys:    bson.D{{Key: "channelId", Value: 1}, {Key: "clientMessageId", Value: 1}},
			Options: options.Index().SetUnique(true),
		},
	}
}
