package bus_test

import (
	"context"

	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/pubsub/pubsubtest"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

const testReportSnapshotsQueue = "chat.report-snapshots"

// messageFinder es un bus.SnapshotMessages sobre un mapa por canal y mensaje.
type messageFinder struct {
	messages map[string]domain.Message // clave: channelID + "/" + messageID
	err      error
}

func (f *messageFinder) Find(_ context.Context, channelID, messageID string) (domain.Message, error) {
	if f.err != nil {
		return domain.Message{}, f.err
	}
	msg, ok := f.messages[channelID+"/"+messageID]
	if !ok {
		return domain.Message{}, domain.ErrMessageNotFound
	}
	return msg, nil
}

// snapshotRecorder es un bus.SnapshotWriter que guarda como el store: el
// segundo Save de un reporte conserva el primero.
type snapshotRecorder struct {
	mu    sync.Mutex
	saved map[string]domain.ReportSnapshot
}

func (r *snapshotRecorder) Save(_ context.Context, s domain.ReportSnapshot) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.saved == nil {
		r.saved = map[string]domain.ReportSnapshot{}
	}
	if _, ok := r.saved[s.ReportID]; !ok {
		r.saved[s.ReportID] = s
	}
	return nil
}

func (r *snapshotRecorder) all() []domain.ReportSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]domain.ReportSnapshot, 0, len(r.saved))
	for _, s := range r.saved {
		out = append(out, s)
	}
	return out
}

type reportFixture struct {
	memBus    *pubsubtest.Bus
	finder    *messageFinder
	snapshots *snapshotRecorder
	channelID string
	reporter  string
	author    string
	created   time.Time
}

func newReportFixture(t *testing.T) *reportFixture {
	t.Helper()
	f := &reportFixture{
		memBus:    pubsubtest.New(),
		finder:    &messageFinder{messages: map[string]domain.Message{}},
		snapshots: &snapshotRecorder{},
		channelID: uuid.NewString(),
		reporter:  uuid.NewString(),
		author:    uuid.NewString(),
		created:   time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC),
	}
	require.NoError(t, bus.SubscribeReportSnapshots(context.Background(), f.memBus, testReportSnapshotsQueue, f.finder, f.snapshots, discardLogger))
	return f
}

func (f *reportFixture) message(author, content string, edited, deleted *time.Time) domain.Message {
	msg := domain.Message{
		ID: uuid.NewString(), ChannelID: f.channelID, ServerID: serverID,
		AuthorID: author, Content: content, CreatedAt: f.created, EditedAt: edited, DeletedAt: deleted,
	}
	f.finder.messages[f.channelID+"/"+msg.ID] = msg
	return msg
}

func (f *reportFixture) reportMessage(t *testing.T, reportID, channelID, messageID string) {
	t.Helper()
	require.NoError(t, f.memBus.Publish(context.Background(), communityEvent(t, bus.EventReportCreated, bus.ReportCreated{
		ReportID: reportID, ServerID: serverID, ReporterID: f.reporter,
		TargetType: bus.ReportTargetMessage, TargetID: messageID, ChannelID: &channelID,
	})))
}

func TestCapturesMessageContent(t *testing.T) {
	f := newReportFixture(t)
	edited := f.created.Add(time.Minute)
	msg := f.message(f.author, "Insulta a todos", &edited, nil)
	reportID := uuid.NewString()

	f.reportMessage(t, reportID, f.channelID, msg.ID)

	got := f.snapshots.all()
	require.Len(t, got, 1, "want 1 copia")
	assert.Equal(t, reportID, got[0].ReportID)
	assert.Equal(t, serverID, got[0].ServerID)
	assert.Equal(t, f.channelID, got[0].ChannelID)
	assert.Equal(t, msg.ID, got[0].MessageID)
	assert.Equal(t, domain.SnapshotCaptured, got[0].Status)
	assert.Equal(t, f.author, got[0].AuthorID)
	assert.Equal(t, "Insulta a todos", got[0].Content)
	assert.Equal(t, &f.created, got[0].CreatedAt)
	assert.Equal(t, &edited, got[0].EditedAt)
	assert.Nil(t, got[0].DeletedAt)
	assert.False(t, got[0].CapturedAt.IsZero())
}

// Un mensaje puede ser solo un adjunto: la copia guarda sus referencias
// (no el archivo), así el moderador ve qué se reportó.
func TestCapturesMessageAttachments(t *testing.T) {
	f := newReportFixture(t)
	msg := f.message(f.author, "", nil, nil)
	msg.Attachments = []domain.Attachment{
		{URL: "https://res.cloudinary.com/demo/image/upload/foto.png", Filename: "foto.png", ContentType: "image/png"},
		{URL: "https://res.cloudinary.com/demo/raw/upload/reglas.pdf", Filename: "reglas.pdf", ContentType: "application/pdf"},
	}
	f.finder.messages[f.channelID+"/"+msg.ID] = msg

	f.reportMessage(t, uuid.NewString(), f.channelID, msg.ID)

	got := f.snapshots.all()
	require.Len(t, got, 1, "want 1 copia")
	assert.Equal(t, domain.SnapshotCaptured, got[0].Status)
	assert.Empty(t, got[0].Content)
	assert.Equal(t, msg.Attachments, got[0].Attachments)
}

func TestCapturesDeletedMessageContent(t *testing.T) {
	f := newReportFixture(t)
	deleted := f.created.Add(time.Hour)
	msg := f.message(f.author, "lo que borró", nil, &deleted)

	f.reportMessage(t, uuid.NewString(), f.channelID, msg.ID)

	got := f.snapshots.all()
	require.Len(t, got, 1, "want 1 copia")
	assert.Equal(t, domain.SnapshotCaptured, got[0].Status)
	assert.Equal(t, "lo que borró", got[0].Content)
	assert.Equal(t, &deleted, got[0].DeletedAt)
}

func TestMissingMessageSavesInvalid(t *testing.T) {
	f := newReportFixture(t)

	f.reportMessage(t, uuid.NewString(), f.channelID, uuid.NewString())

	got := f.snapshots.all()
	require.Len(t, got, 1, "want 1 copia")
	assertInvalid(t, got[0], domain.SnapshotInvalidNotFound)
}

func TestOtherChannelSavesInvalid(t *testing.T) {
	f := newReportFixture(t)
	msg := f.message(f.author, "en otro canal", nil, nil)

	f.reportMessage(t, uuid.NewString(), uuid.NewString(), msg.ID)

	got := f.snapshots.all()
	require.Len(t, got, 1, "want 1 copia")
	assertInvalid(t, got[0], domain.SnapshotInvalidNotFound)
}

func TestOwnMessageSavesInvalid(t *testing.T) {
	f := newReportFixture(t)
	msg := f.message(f.reporter, "mi propio mensaje", nil, nil)

	f.reportMessage(t, uuid.NewString(), f.channelID, msg.ID)

	got := f.snapshots.all()
	require.Len(t, got, 1, "want 1 copia")
	assertInvalid(t, got[0], domain.SnapshotInvalidOwnMessage)
}

func TestDuplicateEventKeepsFirstSnapshot(t *testing.T) {
	f := newReportFixture(t)
	msg := f.message(f.author, "original", nil, nil)
	reportID := uuid.NewString()
	f.reportMessage(t, reportID, f.channelID, msg.ID)

	edited := f.created.Add(time.Minute)
	f.finder.messages[f.channelID+"/"+msg.ID] = domain.Message{
		ID: msg.ID, ChannelID: f.channelID, ServerID: serverID, AuthorID: f.author,
		Content: "editado", CreatedAt: f.created, EditedAt: &edited,
	}
	f.reportMessage(t, reportID, f.channelID, msg.ID)

	got := f.snapshots.all()
	require.Len(t, got, 1, "want 1 copia")
	assert.Equal(t, "original", got[0].Content)
}

func TestUserReportIsIgnored(t *testing.T) {
	f := newReportFixture(t)

	require.NoError(t, f.memBus.Publish(context.Background(), communityEvent(t, bus.EventReportCreated, bus.ReportCreated{
		ReportID: uuid.NewString(), ServerID: serverID, ReporterID: f.reporter,
		TargetType: bus.ReportTargetUser, TargetID: uuid.NewString(),
	})))

	assert.Empty(t, f.snapshots.all())
	assert.Empty(t, f.memBus.DeadLettered())
}

func TestReportSnapshotInvalidPayloadGoesToDeadLetter(t *testing.T) {
	f := newReportFixture(t)
	channelID := f.channelID

	require.NoError(t, f.memBus.Publish(context.Background(), communityEvent(t, bus.EventReportCreated, bus.ReportCreated{
		ReportID: "no-es-un-uuid", ServerID: serverID, ReporterID: f.reporter,
		TargetType: bus.ReportTargetMessage, TargetID: uuid.NewString(), ChannelID: &channelID,
	})))

	assert.Empty(t, f.snapshots.all())
	assert.Len(t, f.memBus.DeadLettered(), 1)
}

func TestReportSnapshotMongoErrorIsRetried(t *testing.T) {
	f := newReportFixture(t)
	f.finder.err = errMongoDown

	f.reportMessage(t, uuid.NewString(), f.channelID, uuid.NewString())

	assert.Empty(t, f.snapshots.all(), "a Mongo error is not a missing message")
	assert.Len(t, f.memBus.DeadLettered(), 1, "retried until the dead letter, not saved as invalid")
}

func TestReportSnapshotsQueue_IsNamedAfterTheService(t *testing.T) {
	assert.Equal(t, "chat.report-snapshots", bus.ReportSnapshotsQueue("chat"))
}

func assertInvalid(t *testing.T, s domain.ReportSnapshot, reason string) {
	t.Helper()
	assert.Equal(t, domain.SnapshotInvalid, s.Status)
	assert.Equal(t, reason, s.InvalidReason)
	assert.Empty(t, s.AuthorID)
	assert.Empty(t, s.Content)
	assert.Nil(t, s.CreatedAt)
	assert.Nil(t, s.EditedAt)
	assert.Nil(t, s.DeletedAt)
}
