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

// VoiceRoomsCollection holds the last snapshot of who is in each voice room:
// one document per channel, with _id = channelId (SCRUM-54, W6).
const VoiceRoomsCollection = "voiceRooms"

// voiceRoomWatermark is the field applyIfNewer compares to decide whether a
// snapshot is newer than the stored one (W7).
const voiceRoomWatermark = "syncedAt"

// VoiceRoomsIndexes is the index ByServer uses: all the rooms of a server
// without scanning the collection.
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

// VoiceRoomStore implements voice.RosterStore on MongoDB.
type VoiceRoomStore struct {
	rooms *mongo.Collection
}

var _ voice.RosterStore = (*VoiceRoomStore)(nil)

// NewVoiceRoomStore builds the roster on db.
func NewVoiceRoomStore(db *mongo.Database) *VoiceRoomStore {
	return &VoiceRoomStore{rooms: db.Collection(VoiceRoomsCollection)}
}

// Save stores the snapshot of room if its SyncedAt is newer than the stored
// one, reusing the conditional upsert of the authorization projection. Two
// instances can process two webhooks of the same room at once, and without the
// watermark the older snapshot could overwrite the newer one.
//
// An empty room is saved with participants: [] and never deleted: deleting it
// would lose the watermark, and a late snapshot would then recreate the
// document with people who already left (W8).
func (s *VoiceRoomStore) Save(ctx context.Context, room domain.VoiceRoom) (bool, error) {
	doc := toVoiceRoomDoc(room)
	return applyIfNewer(ctx, s.rooms, doc.ChannelID, voiceRoomWatermark, doc.SyncedAt, bson.D{
		{Key: "serverId", Value: doc.ServerID},
		{Key: "participants", Value: doc.Participants},
	})
}

// ByServer returns the rooms of serverID that have at least one participant,
// ordered by channel id.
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

// DeleteByChannel deletes the snapshot of a deleted channel.
func (s *VoiceRoomStore) DeleteByChannel(ctx context.Context, channelID string) error {
	if _, err := s.rooms.DeleteOne(ctx, bson.D{{Key: "_id", Value: channelID}}); err != nil {
		return fmt.Errorf("delete voice room of channel: %w", err)
	}
	return nil
}

// toVoiceRoomDoc truncates the dates to milliseconds, the precision Mongo
// stores, so the watermark compares the same before and after a round trip.
// Participants is never nil, so an empty room is stored as [] and not as null.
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
