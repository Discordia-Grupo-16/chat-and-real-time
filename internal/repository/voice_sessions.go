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
	"github.com/Discordia-Grupo-16/discordia-chat/internal/voice"
)

// VoiceSessionsCollection guarda la última sala de voz firmada de cada
// usuario: un documento por usuario.
const VoiceSessionsCollection = "voiceSessions"

// VoiceSessionsIndexes son los índices usados para los cortes por servidor y canal.
func VoiceSessionsIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "channelId", Value: 1}}},
		{Keys: bson.D{{Key: "serverId", Value: 1}}},
	}
}

type voiceSessionDoc struct {
	UserID    string    `bson:"_id"`
	ChannelID string    `bson:"channelId"`
	ServerID  string    `bson:"serverId"`
	JoinedAt  time.Time `bson:"joinedAt"`
}

// VoiceSessionStore implementa voice.SessionStore sobre MongoDB.
type VoiceSessionStore struct {
	sessions *mongo.Collection
}

var _ voice.SessionStore = (*VoiceSessionStore)(nil)

// NewVoiceSessionStore arma el registro de sesiones de voz sobre db.
func NewVoiceSessionStore(db *mongo.Database) *VoiceSessionStore {
	return &VoiceSessionStore{sessions: db.Collection(VoiceSessionsCollection)}
}

// Swap guarda s como la sesión del usuario y devuelve la anterior, o nil si no
// había. Es un solo reemplazo con upsert, así dos uniones simultáneas del mismo
// usuario no pueden perder una sesión.
func (s *VoiceSessionStore) Swap(ctx context.Context, session domain.VoiceSession) (*domain.VoiceSession, error) {
	doc := toVoiceSessionDoc(session)
	opts := options.FindOneAndReplace().
		SetUpsert(true).
		SetReturnDocument(options.Before)

	var previous voiceSessionDoc
	err := s.sessions.FindOneAndReplace(ctx, bson.D{{Key: "_id", Value: doc.UserID}}, doc, opts).Decode(&previous)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("swap voice session: %w", err)
	}
	return previous.toDomain(), nil
}

// Get devuelve la sesión del usuario, o nil si no tiene.
func (s *VoiceSessionStore) Get(ctx context.Context, userID string) (*domain.VoiceSession, error) {
	var doc voiceSessionDoc
	err := s.sessions.FindOne(ctx, bson.D{{Key: "_id", Value: userID}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get voice session: %w", err)
	}
	return doc.toDomain(), nil
}

// ByServer devuelve las sesiones registradas en serverID.
func (s *VoiceSessionStore) ByServer(ctx context.Context, serverID string) ([]domain.VoiceSession, error) {
	cur, err := s.sessions.Find(ctx, bson.D{{Key: "serverId", Value: serverID}})
	if err != nil {
		return nil, fmt.Errorf("find voice sessions by server: %w", err)
	}
	defer cur.Close(ctx)
	var docs []voiceSessionDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("decode voice sessions by server: %w", err)
	}
	sessions := make([]domain.VoiceSession, len(docs))
	for i, doc := range docs {
		sessions[i] = *doc.toDomain()
	}
	return sessions, nil
}

// DeleteIfUnchanged borra la sesión solo si sigue siendo la misma sala y el
// mismo JoinedAt: si el usuario ya se unió a otra sala, no la toca.
func (s *VoiceSessionStore) DeleteIfUnchanged(ctx context.Context, session domain.VoiceSession) error {
	doc := toVoiceSessionDoc(session)
	filter := bson.D{
		{Key: "_id", Value: doc.UserID},
		{Key: "channelId", Value: doc.ChannelID},
		{Key: "joinedAt", Value: doc.JoinedAt},
	}
	if _, err := s.sessions.DeleteOne(ctx, filter); err != nil {
		return fmt.Errorf("delete voice session: %w", err)
	}
	return nil
}

// DeleteByChannel borra todas las sesiones de un canal.
func (s *VoiceSessionStore) DeleteByChannel(ctx context.Context, channelID string) error {
	if _, err := s.sessions.DeleteMany(ctx, bson.D{{Key: "channelId", Value: channelID}}); err != nil {
		return fmt.Errorf("delete voice sessions of channel: %w", err)
	}
	return nil
}

// toVoiceSessionDoc trunca JoinedAt a milisegundos, la precisión con la que
// Mongo guarda las fechas, para que DeleteIfUnchanged compare igual una
// sesión recién firmada y una leída de la base.
func toVoiceSessionDoc(s domain.VoiceSession) voiceSessionDoc {
	return voiceSessionDoc{
		UserID:    s.UserID,
		ChannelID: s.ChannelID,
		ServerID:  s.ServerID,
		JoinedAt:  s.JoinedAt.UTC().Truncate(time.Millisecond),
	}
}

func (d voiceSessionDoc) toDomain() *domain.VoiceSession {
	return &domain.VoiceSession{
		UserID:    d.UserID,
		ChannelID: d.ChannelID,
		ServerID:  d.ServerID,
		JoinedAt:  d.JoinedAt.UTC(),
	}
}
