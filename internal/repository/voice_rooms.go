package repository

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/voice"
)

// VoiceRoomsCollection guarda la última foto de quién está en cada sala de
// voz: un documento por canal, con _id = channelId (SCRUM-54, W6).
const VoiceRoomsCollection = "voiceRooms"

// voiceRoomWatermark es el campo que compara applyIfNewer para saber si una
// foto es más nueva que la guardada (W7).
const voiceRoomWatermark = "syncedAt"

// VoiceRoomsIndexes es el índice que usa ByServer: todas las salas de un
// servidor sin recorrer la colección.
func VoiceRoomsIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "serverId", Value: 1}}},
	}
}

type voiceParticipantDoc struct {
	UserID   string    `bson:"userId"`
	JoinedAt time.Time `bson:"joinedAt"`
}

type voiceRoomDoc struct {
	ChannelID    string                `bson:"_id"`
	ServerID     string                `bson:"serverId"`
	Participants []voiceParticipantDoc `bson:"participants"`
	SyncedAt     time.Time             `bson:"syncedAt"`
}

// VoiceRoomStore implementa voice.RosterStore sobre MongoDB.
type VoiceRoomStore struct {
	rooms *mongo.Collection
}

var _ voice.RosterStore = (*VoiceRoomStore)(nil)

// NewVoiceRoomStore arma el roster sobre db.
func NewVoiceRoomStore(db *mongo.Database) *VoiceRoomStore {
	return &VoiceRoomStore{rooms: db.Collection(VoiceRoomsCollection)}
}

// Save guarda la foto de room si su SyncedAt es más nuevo que el guardado, con
// el mismo upsert condicional de la proyección de autorización. Dos instancias
// pueden procesar a la vez dos webhooks de la misma sala, y sin la marca de
// agua la foto más vieja podría pisar a la más nueva.
//
// Una sala vacía se guarda con participants: [] y no se borra: borrarla
// perdería la marca de agua, y una foto atrasada volvería a crear el documento
// con gente que ya se fue (W8).
func (s *VoiceRoomStore) Save(ctx context.Context, room domain.VoiceRoom) (bool, error) {
	doc := toVoiceRoomDoc(room)
	return applyIfNewer(ctx, s.rooms, doc.ChannelID, voiceRoomWatermark, doc.SyncedAt, bson.D{
		{Key: "serverId", Value: doc.ServerID},
		{Key: "participants", Value: doc.Participants},
	})
}

// ByServer devuelve las salas de serverID con al menos un participante,
// ordenadas por id de canal.
func (s *VoiceRoomStore) ByServer(ctx context.Context, serverID string) ([]domain.VoiceRoom, error) {
	cursor, err := s.rooms.Find(ctx, bson.D{
		{Key: "serverId", Value: serverID},
		{Key: "participants.0", Value: bson.D{{Key: "$exists", Value: true}}},
	}, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return nil, fmt.Errorf("find voice rooms of server: %w", err)
	}

	var docs []voiceRoomDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("read voice rooms of server: %w", err)
	}

	rooms := make([]domain.VoiceRoom, 0, len(docs))
	for _, d := range docs {
		rooms = append(rooms, d.toDomain())
	}
	return rooms, nil
}

// DeleteByChannel borra la foto de un canal borrado.
func (s *VoiceRoomStore) DeleteByChannel(ctx context.Context, channelID string) error {
	if _, err := s.rooms.DeleteOne(ctx, bson.D{{Key: "_id", Value: channelID}}); err != nil {
		return fmt.Errorf("delete voice room of channel: %w", err)
	}
	return nil
}

// toVoiceRoomDoc trunca las fechas a milisegundos, la precisión con la que
// Mongo las guarda, para que la marca de agua compare igual antes y después de
// ir y volver de la base. Participants nunca es nil: una sala vacía se guarda
// como [] y no como null.
func toVoiceRoomDoc(r domain.VoiceRoom) voiceRoomDoc {
	participants := make([]voiceParticipantDoc, 0, len(r.Participants))
	for _, p := range r.Participants {
		participants = append(participants, voiceParticipantDoc{
			UserID:   p.UserID,
			JoinedAt: p.JoinedAt.UTC().Truncate(time.Millisecond),
		})
	}
	return voiceRoomDoc{
		ChannelID:    r.ChannelID,
		ServerID:     r.ServerID,
		Participants: participants,
		SyncedAt:     r.SyncedAt.UTC().Truncate(time.Millisecond),
	}
}

func (d voiceRoomDoc) toDomain() domain.VoiceRoom {
	participants := make([]domain.VoiceParticipant, 0, len(d.Participants))
	for _, p := range d.Participants {
		participants = append(participants, domain.VoiceParticipant{UserID: p.UserID, JoinedAt: p.JoinedAt.UTC()})
	}
	return domain.VoiceRoom{
		ChannelID:    d.ChannelID,
		ServerID:     d.ServerID,
		Participants: participants,
		SyncedAt:     d.SyncedAt.UTC(),
	}
}
