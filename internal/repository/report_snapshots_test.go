package repository_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
)

func reportSnapshotStoreForTest(t *testing.T) *repository.ReportSnapshotStore {
	t.Helper()

	client, cfg := connectForTest(t)
	db := client.Database(fmt.Sprintf("%s_test_%d", cfg.MongoDB, time.Now().UnixNano()))
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
	})
	require.NoError(t, repository.EnsureIndexes(context.Background(), db, repository.IndexSpecs{
		repository.ReportSnapshotsCollection: repository.ReportSnapshotsIndexes(),
	}))
	return repository.NewReportSnapshotStore(db)
}

var snapshotAt = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

func capturedSnapshot(serverID, messageID, content string) domain.ReportSnapshot {
	created := snapshotAt.Add(-time.Hour)
	edited := snapshotAt.Add(-time.Minute)
	return domain.ReportSnapshot{
		ReportID:   uuid.NewString(),
		ServerID:   serverID,
		ChannelID:  uuid.NewString(),
		MessageID:  messageID,
		Status:     domain.SnapshotCaptured,
		AuthorID:   uuid.NewString(),
		Content:    content,
		CreatedAt:  &created,
		EditedAt:   &edited,
		CapturedAt: snapshotAt,
	}
}

func TestReportSnapshotStore_SaveAndReadACapturedOne(t *testing.T) {
	store := reportSnapshotStoreForTest(t)
	want := capturedSnapshot(uuid.NewString(), uuid.NewString(), "Insulta a todos")

	require.NoError(t, store.Save(context.Background(), want))
	got, err := store.ByMessages(context.Background(), want.ServerID, []string{want.MessageID})

	require.NoError(t, err)
	assert.Equal(t, []domain.ReportSnapshot{want}, got)
}

func TestReportSnapshotStore_SaveAndReadOneWithAttachments(t *testing.T) {
	store := reportSnapshotStoreForTest(t)
	want := capturedSnapshot(uuid.NewString(), uuid.NewString(), "")
	want.Attachments = []domain.Attachment{
		{URL: "https://res.cloudinary.com/demo/image/upload/foto.png", Filename: "foto.png", ContentType: "image/png"},
	}

	require.NoError(t, store.Save(context.Background(), want))
	got, err := store.ByMessages(context.Background(), want.ServerID, []string{want.MessageID})

	require.NoError(t, err)
	assert.Equal(t, []domain.ReportSnapshot{want}, got)
}

func TestReportSnapshotStore_SaveAndReadAnInvalidOne(t *testing.T) {
	store := reportSnapshotStoreForTest(t)
	want := domain.ReportSnapshot{
		ReportID:      uuid.NewString(),
		ServerID:      uuid.NewString(),
		ChannelID:     uuid.NewString(),
		MessageID:     uuid.NewString(),
		Status:        domain.SnapshotInvalid,
		InvalidReason: domain.SnapshotInvalidNotFound,
		CapturedAt:    snapshotAt,
	}

	require.NoError(t, store.Save(context.Background(), want))
	got, err := store.ByMessages(context.Background(), want.ServerID, []string{want.MessageID})

	require.NoError(t, err)
	assert.Equal(t, []domain.ReportSnapshot{want}, got)
}

func TestReportSnapshotStore_ASecondSaveKeepsTheFirstCopy(t *testing.T) {
	store := reportSnapshotStoreForTest(t)
	first := capturedSnapshot(uuid.NewString(), uuid.NewString(), "original")
	second := first
	second.Content = "editado después"

	require.NoError(t, store.Save(context.Background(), first))
	require.NoError(t, store.Save(context.Background(), second))
	got, err := store.ByMessages(context.Background(), first.ServerID, []string{first.MessageID})

	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "original", got[0].Content)
}

func TestReportSnapshotStore_ByMessagesOnlyThatServerAndThoseMessages(t *testing.T) {
	store := reportSnapshotStoreForTest(t)
	server, message := uuid.NewString(), uuid.NewString()
	one := capturedSnapshot(server, message, "uno")
	two := capturedSnapshot(server, message, "dos")
	otherMessage := capturedSnapshot(server, uuid.NewString(), "otro mensaje")
	otherServer := capturedSnapshot(uuid.NewString(), message, "otro servidor")
	for _, s := range []domain.ReportSnapshot{one, two, otherMessage, otherServer} {
		require.NoError(t, store.Save(context.Background(), s))
	}

	got, err := store.ByMessages(context.Background(), server, []string{message})

	require.NoError(t, err)
	assert.ElementsMatch(t, []domain.ReportSnapshot{one, two}, got)
}

func TestReportSnapshotStore_ByMessagesWithNothingSavedIsEmpty(t *testing.T) {
	store := reportSnapshotStoreForTest(t)

	got, err := store.ByMessages(context.Background(), uuid.NewString(), []string{uuid.NewString()})

	require.NoError(t, err)
	assert.Empty(t, got)
}
