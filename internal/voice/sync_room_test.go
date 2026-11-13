package voice

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

var errPublishDown = assert.AnError

func TestService_SyncRoom(t *testing.T) {
	t.Parallel()

	const otherUserID = "b2c3d4e5-f6a7-4b8c-9d0e-1f2a3b4c5d6e"
	people := []domain.VoiceParticipant{
		{UserID: userID, JoinedAt: signedAt.Add(-time.Minute)},
		{UserID: otherUserID, JoinedAt: signedAt.Add(-time.Second)},
	}
	tests := []struct {
		name            string
		roomName        string
		noLiveKit       bool
		prepare         func(*issueFixture)
		expectedErr     error
		expectedSaved   []domain.VoiceRoom
		expectedPublish bool
	}{
		{
			name:     "a room with people is saved and published",
			roomName: voiceChannelID,
			prepare:  func(f *issueFixture) { f.rooms.participants = people },
			expectedSaved: []domain.VoiceRoom{{
				ChannelID: voiceChannelID, ServerID: serverID, Participants: people, SyncedAt: signedAt,
			}},
			expectedPublish: true,
		},
		{
			name:     "an empty room is saved empty and published",
			roomName: voiceChannelID,
			prepare:  func(f *issueFixture) { f.rooms.participants = []domain.VoiceParticipant{} },
			expectedSaved: []domain.VoiceRoom{{
				ChannelID: voiceChannelID, ServerID: serverID, Participants: []domain.VoiceParticipant{}, SyncedAt: signedAt,
			}},
			expectedPublish: true,
		},
		{
			name:     "an older snapshot is saved without publishing",
			roomName: voiceChannelID,
			prepare: func(f *issueFixture) {
				f.rooms.participants = people
				f.roster.stale = true
			},
			expectedSaved: []domain.VoiceRoom{{
				ChannelID: voiceChannelID, ServerID: serverID, Participants: people, SyncedAt: signedAt,
			}},
		},
		{
			name:     "an unknown channel does nothing",
			roomName: "canal-inexistente",
		},
		{
			name:     "a text channel does nothing",
			roomName: textChannelID,
		},
		{
			name:      "voice not configured does nothing",
			roomName:  voiceChannelID,
			noLiveKit: true,
		},
		{
			name:        "a failing channel projection is an error",
			roomName:    voiceChannelID,
			prepare:     func(f *issueFixture) { f.projection.channelErr = errStoreDown },
			expectedErr: errStoreDown,
		},
		{
			name:        "a LiveKit failure is an error and saves nothing",
			roomName:    voiceChannelID,
			prepare:     func(f *issueFixture) { f.rooms.listErr = errLiveKitDown },
			expectedErr: errLiveKitDown,
		},
		{
			name:        "a failing store is an error and publishes nothing",
			roomName:    voiceChannelID,
			prepare:     func(f *issueFixture) { f.roster.saveErr = errStoreDown },
			expectedErr: errStoreDown,
		},
		{
			name:     "a failing publish is returned so LiveKit retries",
			roomName: voiceChannelID,
			prepare: func(f *issueFixture) {
				f.rooms.participants = people
				f.publisher.err = errPublishDown
			},
			expectedErr: errPublishDown,
			expectedSaved: []domain.VoiceRoom{{
				ChannelID: voiceChannelID, ServerID: serverID, Participants: people, SyncedAt: signedAt,
			}},
			expectedPublish: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newIssueFixture()
			if tt.prepare != nil {
				tt.prepare(f)
			}

			err := f.service(!tt.noLiveKit).SyncRoom(context.Background(), tt.roomName, correlationID)

			if tt.expectedErr != nil {
				require.ErrorIs(t, err, tt.expectedErr)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.expectedSaved, f.roster.saved)
			if !tt.expectedPublish {
				assert.Empty(t, f.publisher.published)
				return
			}
			require.Len(t, f.publisher.published, 1)
			assert.Equal(t, tt.expectedSaved[0], f.publisher.published[0].room)
			assert.Equal(t, correlationID, f.publisher.published[0].correlationID)
		})
	}
}

func TestService_SyncRoomReadsTheRoomOfTheChannelWithTheConfiguredTimeout(t *testing.T) {
	t.Parallel()
	f := newIssueFixture()

	require.NoError(t, f.service(true).SyncRoom(context.Background(), voiceChannelID, correlationID))

	assert.Equal(t, []string{voiceChannelID}, f.rooms.listed)
	require.True(t, f.rooms.listHasLimit)
	assert.WithinDuration(t, time.Now().Add(apiTimeout), f.rooms.listDeadline, time.Second)
}

func TestService_SyncRoomTakesSyncedAtBeforeReadingLiveKitAndTruncatesToMilliseconds(t *testing.T) {
	t.Parallel()
	f := newIssueFixture()
	current := signedAt.Add(123456789 * time.Nanosecond)
	f.now = func() time.Time { return current }
	// While LiveKit answers, the clock moves forward.
	f.rooms.onList = func() { current = current.Add(time.Minute) }

	require.NoError(t, f.service(true).SyncRoom(context.Background(), voiceChannelID, correlationID))

	expected := signedAt.Add(123 * time.Millisecond)
	require.Len(t, f.roster.saved, 1)
	assert.Equal(t, expected, f.roster.saved[0].SyncedAt, "taken before the call, truncated to ms")
	require.Len(t, f.publisher.published, 1)
	assert.Equal(t, f.roster.saved[0].SyncedAt, f.publisher.published[0].room.SyncedAt,
		"frame and snapshot carry exactly the same value")
}
