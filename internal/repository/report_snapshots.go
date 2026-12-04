package repository

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// ReportSnapshotsCollection guarda la copia de cada mensaje reportado, una por
// reporte, con el id del reporte de community como _id (ADR-0021).
const ReportSnapshotsCollection = "reportSnapshots"

// ReportSnapshotsIndexes son los índices de la colección: {serverId,
// messageId} para la lectura de los moderadores, que pide las copias de una
// página de mensajes de un servidor, y para borrarlas con el servidor.
func ReportSnapshotsIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "serverId", Value: 1}, {Key: "messageId", Value: 1}}},
	}
}

type reportSnapshotDoc struct {
	ID            string `bson:"_id"`
	ServerID      string `bson:"serverId"`
	ChannelID     string `bson:"channelId"`
	MessageID     string `bson:"messageId"`
	Status        string `bson:"status"`
	InvalidReason string `bson:"invalidReason,omitempty"`
	AuthorID      string `bson:"authorId,omitempty"`
	Content       string `bson:"content,omitempty"`
	// Las referencias a los adjuntos, con la misma forma que en messages.
	Attachments []attachmentDoc `bson:"attachments,omitempty"`
	CreatedAt   *time.Time      `bson:"createdAt,omitempty"`
	EditedAt    *time.Time      `bson:"editedAt,omitempty"`
	DeletedAt   *time.Time      `bson:"deletedAt,omitempty"`
	CapturedAt  time.Time       `bson:"capturedAt"`
}

func toReportSnapshotDoc(s domain.ReportSnapshot) reportSnapshotDoc {
	return reportSnapshotDoc{
		ID:            s.ReportID,
		ServerID:      s.ServerID,
		ChannelID:     s.ChannelID,
		MessageID:     s.MessageID,
		Status:        string(s.Status),
		InvalidReason: s.InvalidReason,
		AuthorID:      s.AuthorID,
		Content:       s.Content,
		Attachments:   toAttachmentDocs(s.Attachments),
		CreatedAt:     s.CreatedAt,
		EditedAt:      s.EditedAt,
		DeletedAt:     s.DeletedAt,
		CapturedAt:    s.CapturedAt,
	}
}

func (d reportSnapshotDoc) toDomain() domain.ReportSnapshot {
	return domain.ReportSnapshot{
		ReportID:      d.ID,
		ServerID:      d.ServerID,
		ChannelID:     d.ChannelID,
		MessageID:     d.MessageID,
		Status:        domain.SnapshotStatus(d.Status),
		InvalidReason: d.InvalidReason,
		AuthorID:      d.AuthorID,
		Content:       d.Content,
		Attachments:   fromAttachmentDocs(d.Attachments),
		CreatedAt:     utcPtr(d.CreatedAt),
		EditedAt:      utcPtr(d.EditedAt),
		DeletedAt:     utcPtr(d.DeletedAt),
		CapturedAt:    d.CapturedAt.UTC(),
	}
}

func toAttachmentDocs(attachments []domain.Attachment) []attachmentDoc {
	if len(attachments) == 0 {
		return nil
	}
	docs := make([]attachmentDoc, len(attachments))
	for i, a := range attachments {
		docs[i] = attachmentDoc{URL: a.URL, Filename: a.Filename, ContentType: a.ContentType}
	}
	return docs
}

func fromAttachmentDocs(docs []attachmentDoc) []domain.Attachment {
	if len(docs) == 0 {
		return nil
	}
	attachments := make([]domain.Attachment, len(docs))
	for i, d := range docs {
		attachments[i] = domain.Attachment{URL: d.URL, Filename: d.Filename, ContentType: d.ContentType}
	}
	return attachments
}

func utcPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

// ReportSnapshotStore persiste las copias de los mensajes reportados.
type ReportSnapshotStore struct {
	coll *mongo.Collection
}

// NewReportSnapshotStore arma el store sobre db.
func NewReportSnapshotStore(db *mongo.Database) *ReportSnapshotStore {
	return &ReportSnapshotStore{coll: db.Collection(ReportSnapshotsCollection)}
}

// Save guarda la copia s si todavía no había una para ese reporte. Un segundo
// Save del mismo reporte (el evento duplicado) no pisa la primera: la copia es
// la del primer momento en que chat procesó el reporte.
func (s *ReportSnapshotStore) Save(ctx context.Context, snapshot domain.ReportSnapshot) error {
	doc := toReportSnapshotDoc(snapshot)
	_, err := s.coll.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: doc.ID}},
		bson.D{{Key: "$setOnInsert", Value: doc}},
		options.UpdateOne().SetUpsert(true),
	)
	if err != nil && !mongo.IsDuplicateKeyError(err) {
		return fmt.Errorf("save report snapshot %s: %w", doc.ID, err)
	}
	return nil
}

// ByMessages devuelve las copias de esos mensajes en serverID, válidas o no.
// Un mensaje reportado por varias personas trae una copia por reporte.
func (s *ReportSnapshotStore) ByMessages(ctx context.Context, serverID string, messageIDs []string) ([]domain.ReportSnapshot, error) {
	cursor, err := s.coll.Find(ctx, bson.D{
		{Key: "serverId", Value: serverID},
		{Key: "messageId", Value: bson.D{{Key: "$in", Value: messageIDs}}},
	})
	if err != nil {
		return nil, fmt.Errorf("find report snapshots of server %s: %w", serverID, err)
	}
	var docs []reportSnapshotDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("decode report snapshots of server %s: %w", serverID, err)
	}
	snapshots := make([]domain.ReportSnapshot, 0, len(docs))
	for _, doc := range docs {
		snapshots = append(snapshots, doc.toDomain())
	}
	return snapshots, nil
}
