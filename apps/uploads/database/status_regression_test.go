package database

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"testing"

	"github.com/OdyseeTeam/odysee-api/pkg/migrator"

	"github.com/Pallinder/go-randomdata"
	"github.com/sqlc-dev/pqtype"
	"github.com/stretchr/testify/suite"
)

type statusRegressionSuite struct {
	suite.Suite

	db      *sql.DB
	queries *Queries
	cleanup migrator.TestDBCleanup
}

func TestStatusRegressionSuite(t *testing.T) {
	suite.Run(t, new(statusRegressionSuite))
}

func (s *statusRegressionSuite) SetupSuite() {
	db, cleanup, err := migrator.CreateTestDB(migrator.DefaultDBConfig(), MigrationsFS)
	s.Require().NoError(err)
	s.db = db
	s.queries = New(db)
	s.cleanup = cleanup
}

func (s *statusRegressionSuite) TearDownSuite() {
	s.Require().NoError(s.cleanup())
}

func (s *statusRegressionSuite) createUpload() (Upload, int32) {
	userID := int32(randomdata.Number(1, 999999))
	uploadID := randomdata.Alphanumeric(32)
	up, err := s.queries.CreateUpload(context.Background(), CreateUploadParams{
		ID:     uploadID,
		UserID: userID,
		Size:   1024,
	})
	s.Require().NoError(err)
	s.Equal(UploadStatusCreated, up.Status)
	return up, userID
}

func (s *statusRegressionSuite) getUpload(userID int32, id string) Upload {
	up, err := s.queries.GetUpload(context.Background(), GetUploadParams{
		UserID: userID,
		ID:     id,
	})
	s.Require().NoError(err)
	return up
}

// TestUploadStatusLifecycle verifies the happy path:
// created → completed → processed.
func (s *statusRegressionSuite) TestUploadStatusLifecycle() {
	up, userID := s.createUpload()
	s.Equal(UploadStatusCreated, up.Status)

	err := s.queries.MarkUploadCompleted(context.Background(), MarkUploadCompletedParams{
		UserID:   userID,
		ID:       up.ID,
		Filename: "test.mp4",
		Key:      "abc123",
	})
	s.Require().NoError(err)
	up = s.getUpload(userID, up.ID)
	s.Equal(UploadStatusCompleted, up.Status)
	s.Equal("test.mp4", up.Filename)
	s.Equal("abc123", up.Key)

	err = s.queries.MarkUploadProcessed(context.Background(), MarkUploadProcessedParams{
		ID:     up.ID,
		SDHash: "deadbeef",
		Meta:   pqtype.NullRawMessage{RawMessage: []byte(`{"size":1024}`), Valid: true},
	})
	s.Require().NoError(err)
	up = s.getUpload(userID, up.ID)
	s.Equal(UploadStatusProcessed, up.Status)
	s.Equal("deadbeef", up.SDHash)
}

// TestMarkUploadTerminated_SetsCompleted documents a known bug:
// MarkUploadTerminated writes 'completed' instead of 'terminated'.
// Clients currently depend on this behavior — if the SQL is fixed,
// this test must be updated alongside the client.
func (s *statusRegressionSuite) TestMarkUploadTerminated_SetsCompleted() {
	up, userID := s.createUpload()

	err := s.queries.MarkUploadTerminated(context.Background(), MarkUploadTerminatedParams{
		UserID: userID,
		ID:     up.ID,
	})
	s.Require().NoError(err)

	up = s.getUpload(userID, up.ID)
	s.Equal(UploadStatusCompleted, up.Status,
		"MarkUploadTerminated currently writes 'completed', not 'terminated'. "+
			"If this assertion fails, someone fixed the SQL — update client expectations.")
}

// TestRecordUploadProgress_OnlyWorksForCreatedAndReceiving verifies the
// one existing status guard: progress updates are silently ignored for
// completed, processed, and terminated uploads.
func (s *statusRegressionSuite) TestRecordUploadProgress_OnlyWorksForCreatedAndReceiving() {
	ctx := context.Background()

	s.Run("works for created", func() {
		up, userID := s.createUpload()
		err := s.queries.RecordUploadProgress(ctx, RecordUploadProgressParams{
			UserID:   userID,
			ID:       up.ID,
			Received: 512,
		})
		s.NoError(err)
		up = s.getUpload(userID, up.ID)
		s.EqualValues(512, up.Received)
	})

	s.Run("no-op for completed", func() {
		up, userID := s.createUpload()
		s.Require().NoError(s.queries.MarkUploadCompleted(ctx, MarkUploadCompletedParams{
			UserID: userID, ID: up.ID, Filename: "f", Key: "k",
		}))
		err := s.queries.RecordUploadProgress(ctx, RecordUploadProgressParams{
			UserID: userID, ID: up.ID, Received: 999,
		})
		s.NoError(err)
		up = s.getUpload(userID, up.ID)
		s.EqualValues(0, up.Received, "progress should not update for completed uploads")
	})

	s.Run("no-op for processed", func() {
		up, userID := s.createUpload()
		s.Require().NoError(s.queries.MarkUploadCompleted(ctx, MarkUploadCompletedParams{
			UserID: userID, ID: up.ID, Filename: "f", Key: "k",
		}))
		s.Require().NoError(s.queries.MarkUploadProcessed(ctx, MarkUploadProcessedParams{
			ID: up.ID, SDHash: "sd", Meta: pqtype.NullRawMessage{},
		}))
		err := s.queries.RecordUploadProgress(ctx, RecordUploadProgressParams{
			UserID: userID, ID: up.ID, Received: 999,
		})
		s.NoError(err)
		up = s.getUpload(userID, up.ID)
		s.EqualValues(0, up.Received, "progress should not update for processed uploads")
	})
}

// TestMarkUploadCompleted_NoStatusGuard documents that MarkUploadCompleted
// has no WHERE status guard. A late-arriving TUS CompleteUploads hook can
// regress a 'processed' upload back to 'completed'.
func (s *statusRegressionSuite) TestMarkUploadCompleted_NoStatusGuard() {
	ctx := context.Background()
	up, userID := s.createUpload()

	s.Require().NoError(s.queries.MarkUploadCompleted(ctx, MarkUploadCompletedParams{
		UserID: userID, ID: up.ID, Filename: "f", Key: "k",
	}))
	s.Require().NoError(s.queries.MarkUploadProcessed(ctx, MarkUploadProcessedParams{
		ID: up.ID, SDHash: "sd1", Meta: pqtype.NullRawMessage{},
	}))
	up = s.getUpload(userID, up.ID)
	s.Equal(UploadStatusProcessed, up.Status)

	err := s.queries.MarkUploadCompleted(ctx, MarkUploadCompletedParams{
		UserID: userID, ID: up.ID, Filename: "late.mp4", Key: "late-key",
	})
	s.NoError(err, "MarkUploadCompleted should succeed even on a processed upload (no guard)")

	up = s.getUpload(userID, up.ID)
	s.Equal(UploadStatusCompleted, up.Status,
		"status regressed from 'processed' to 'completed' — this is the known unguarded behavior")
	s.Equal("late.mp4", up.Filename, "filename was overwritten by the late completion")
}

// TestMarkUploadProcessed_NoStatusGuard documents that MarkUploadProcessed
// overwrites any status — even a terminated upload.
func (s *statusRegressionSuite) TestMarkUploadProcessed_NoStatusGuard() {
	ctx := context.Background()
	up, userID := s.createUpload()

	s.Require().NoError(s.queries.MarkUploadTerminated(ctx, MarkUploadTerminatedParams{
		UserID: userID, ID: up.ID,
	}))
	up = s.getUpload(userID, up.ID)
	s.Equal(UploadStatusCompleted, up.Status, "terminated sets 'completed' (known bug)")

	err := s.queries.MarkUploadProcessed(ctx, MarkUploadProcessedParams{
		ID: up.ID, SDHash: "sd2", Meta: pqtype.NullRawMessage{},
	})
	s.NoError(err)

	up = s.getUpload(userID, up.ID)
	s.Equal(UploadStatusProcessed, up.Status,
		"a terminated upload was overwritten to 'processed' — no status guard exists")
}

// TestMarkUploadProcessed_NoUserIDCheck documents that MarkUploadProcessed
// does not check user_id. Any caller with the upload ID can overwrite.
func (s *statusRegressionSuite) TestMarkUploadProcessed_NoUserIDCheck() {
	ctx := context.Background()
	up, userID := s.createUpload()

	s.Require().NoError(s.queries.MarkUploadCompleted(ctx, MarkUploadCompletedParams{
		UserID: userID, ID: up.ID, Filename: "f", Key: "k",
	}))

	err := s.queries.MarkUploadProcessed(ctx, MarkUploadProcessedParams{
		ID:     up.ID,
		SDHash: "any-caller-can-set-this",
		Meta:   pqtype.NullRawMessage{},
	})
	s.NoError(err)

	up = s.getUpload(userID, up.ID)
	s.Equal("any-caller-can-set-this", up.SDHash,
		"MarkUploadProcessed has no user_id check — only id is matched")
}

// TestConcurrentCompletedAndProcessed races MarkUploadCompleted against
// MarkUploadProcessed. Both should succeed; the final status depends on
// which SQL statement committed last (last-writer-wins).
func (s *statusRegressionSuite) TestConcurrentCompletedAndProcessed() {
	ctx := context.Background()
	up, userID := s.createUpload()

	s.Require().NoError(s.queries.MarkUploadCompleted(ctx, MarkUploadCompletedParams{
		UserID: userID, ID: up.ID, Filename: "f", Key: "k",
	}))

	const iterations = 20
	for i := 0; i < iterations; i++ {
		s.Require().NoError(s.queries.MarkUploadProcessed(ctx, MarkUploadProcessedParams{
			ID: up.ID, SDHash: fmt.Sprintf("sd-%d", i), Meta: pqtype.NullRawMessage{},
		}))

		var wg sync.WaitGroup
		var errCompleted, errProcessed error

		wg.Add(2)
		go func() {
			defer wg.Done()
			errCompleted = s.queries.MarkUploadCompleted(ctx, MarkUploadCompletedParams{
				UserID: userID, ID: up.ID, Filename: "race.mp4", Key: "race",
			})
		}()
		go func() {
			defer wg.Done()
			errProcessed = s.queries.MarkUploadProcessed(ctx, MarkUploadProcessedParams{
				ID: up.ID, SDHash: "race-sd", Meta: pqtype.NullRawMessage{},
			})
		}()
		wg.Wait()

		s.NoError(errCompleted, "concurrent MarkUploadCompleted must not error")
		s.NoError(errProcessed, "concurrent MarkUploadProcessed must not error")

		up = s.getUpload(userID, up.ID)
		s.Contains(
			[]UploadStatus{UploadStatusCompleted, UploadStatusProcessed},
			up.Status,
			"final status must be one of the two competing values",
		)
	}
}

// TestStatusRegressionSequence_LateCompletionAfterProcessed simulates the
// full race scenario reported in production: upload completes, forklift
// processes it quickly, then a slow TUS hook fires MarkUploadCompleted.
func (s *statusRegressionSuite) TestStatusRegressionSequence_LateCompletionAfterProcessed() {
	ctx := context.Background()
	up, userID := s.createUpload()

	s.Require().NoError(s.queries.MarkUploadCompleted(ctx, MarkUploadCompletedParams{
		UserID: userID, ID: up.ID, Filename: "video.mp4", Key: "key1",
	}))
	up = s.getUpload(userID, up.ID)
	s.Equal(UploadStatusCompleted, up.Status)

	s.Require().NoError(s.queries.MarkUploadProcessed(ctx, MarkUploadProcessedParams{
		ID: up.ID, SDHash: "final-sd-hash",
		Meta: pqtype.NullRawMessage{RawMessage: []byte(`{"size":2048}`), Valid: true},
	}))
	up = s.getUpload(userID, up.ID)
	s.Equal(UploadStatusProcessed, up.Status)

	err := s.queries.MarkUploadCompleted(ctx, MarkUploadCompletedParams{
		UserID: userID, ID: up.ID, Filename: "video.mp4", Key: "key1",
	})
	s.NoError(err, "late MarkUploadCompleted succeeds (no guard)")

	up = s.getUpload(userID, up.ID)
	s.Equal(UploadStatusCompleted, up.Status,
		"status REGRESSED from 'processed' back to 'completed' — "+
			"this is the production race condition. The upload will be "+
			"re-processed by forklift if it picks up this record again.")
	s.Equal("final-sd-hash", up.SDHash,
		"sd_hash is still set from the prior MarkUploadProcessed — "+
			"MarkUploadCompleted does not clear it, creating an inconsistent state")
}
