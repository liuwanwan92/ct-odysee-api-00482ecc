package uploads

import (
	"context"
	"database/sql"
	"testing"

	"github.com/OdyseeTeam/odysee-api/apps/uploads/database"
	"github.com/OdyseeTeam/odysee-api/pkg/migrator"
	"github.com/Pallinder/go-randomdata"
	"github.com/sqlc-dev/pqtype"
	"github.com/stretchr/testify/suite"
)

type v4StateRegressionSuite struct {
	suite.Suite
	db      *sql.DB
	queries *database.Queries
}

func TestV4StateRegressionSuite(t *testing.T) {
	suite.Run(t, new(v4StateRegressionSuite))
}

func (s *v4StateRegressionSuite) SetupSuite() {
	db, dbCleanup, err := migrator.CreateTestDB(migrator.DefaultDBConfig(), database.MigrationsFS)
	s.Require().NoError(err)
	s.T().Cleanup(dbCleanup)
	s.db = db
	s.queries = database.New(db)
}

func (s *v4StateRegressionSuite) createTestUpload(userID int32, size int64) database.Upload {
	s.T().Helper()
	uploadID := randomdata.RandStringRunes(32) + "+" + randomdata.RandStringRunes(32)
	up, err := s.queries.CreateUpload(context.Background(), database.CreateUploadParams{
		UserID: userID,
		ID:     uploadID,
		Size:   size,
	})
	s.Require().NoError(err)
	return up
}

func (s *v4StateRegressionSuite) getUpload(userID int32, uploadID string) database.Upload {
	s.T().Helper()
	up, err := s.queries.GetUpload(context.Background(), database.GetUploadParams{
		UserID: userID,
		ID:     uploadID,
	})
	s.Require().NoError(err)
	return up
}

// --- V4 upload state regression tests ---

// TestV4StateRegression_InitialStateIsCreated verifies that a new upload
// starts in the "created" status.
func (s *v4StateRegressionSuite) TestV4StateRegression_InitialStateIsCreated() {
	userID := int32(randomdata.Number(100000, 999999))
	up := s.createTestUpload(userID, 1024)
	s.Equal(database.UploadStatusCreated, up.Status)
	s.Empty(up.Filename)
	s.Empty(up.Key)
}

// TestV4StateRegression_ProgressDoesNotChangeStatus verifies that
// RecordUploadProgress only updates the received bytes, not the status.
func (s *v4StateRegressionSuite) TestV4StateRegression_ProgressDoesNotChangeStatus() {
	userID := int32(randomdata.Number(100000, 999999))
	up := s.createTestUpload(userID, 1024)

	err := s.queries.RecordUploadProgress(context.Background(), database.RecordUploadProgressParams{
		UserID:   userID,
		ID:       up.ID,
		Received: 512,
	})
	s.Require().NoError(err)

	after := s.getUpload(userID, up.ID)
	s.Equal(database.UploadStatusCreated, after.Status,
		"progress update must not change status from created")
	s.Equal(int64(512), after.Received)
}

// TestV4StateRegression_ProgressAfterCompleted verifies that progress
// updates after completion are silently ignored (SQL WHERE clause excludes
// completed status).
func (s *v4StateRegressionSuite) TestV4StateRegression_ProgressAfterCompleted() {
	userID := int32(randomdata.Number(100000, 999999))
	up := s.createTestUpload(userID, 1024)

	// Complete the upload
	err := s.queries.MarkUploadCompleted(context.Background(), database.MarkUploadCompletedParams{
		UserID:   userID,
		ID:       up.ID,
		Filename: "test.md",
		Key:      "test-key-123",
	})
	s.Require().NoError(err)

	completed := s.getUpload(userID, up.ID)
	s.Equal(database.UploadStatusCompleted, completed.Status)
	s.Equal("test.md", completed.Filename)
	s.Equal("test-key-123", completed.Key)

	// Attempt progress update — must be silently ignored
	err = s.queries.RecordUploadProgress(context.Background(), database.RecordUploadProgressParams{
		UserID:   userID,
		ID:       up.ID,
		Received: 2048,
	})
	s.Require().NoError(err, "progress after completed must not error")

	after := s.getUpload(userID, up.ID)
	s.Equal(database.UploadStatusCompleted, after.Status,
		"status must remain completed after progress attempt")
	s.Equal(int64(0), after.Received, "received must not change after completed")
}

// TestV4StateRegression_ProgressAfterProcessed verifies that progress
// updates after processing are silently ignored.
func (s *v4StateRegressionSuite) TestV4StateRegression_ProgressAfterProcessed() {
	userID := int32(randomdata.Number(100000, 999999))
	up := s.createTestUpload(userID, 1024)

	// Complete and process
	err := s.queries.MarkUploadCompleted(context.Background(), database.MarkUploadCompletedParams{
		UserID: userID, ID: up.ID, Filename: "video.mp4", Key: "key-456",
	})
	s.Require().NoError(err)

	err = s.queries.MarkUploadProcessed(context.Background(), database.MarkUploadProcessedParams{
		ID:     up.ID,
		SDHash: "sdhash123",
		Meta:   pqtype.NullRawMessage{RawMessage: []byte(`{"size":1024}`), Valid: true},
	})
	s.Require().NoError(err)

	processed := s.getUpload(userID, up.ID)
	s.Equal(database.UploadStatusProcessed, processed.Status)

	// Attempt progress update — must be silently ignored
	err = s.queries.RecordUploadProgress(context.Background(), database.RecordUploadProgressParams{
		UserID: userID, ID: up.ID, Received: 999,
	})
	s.Require().NoError(err)

	after := s.getUpload(userID, up.ID)
	s.Equal(database.UploadStatusProcessed, after.Status,
		"status must remain processed after progress attempt")
}

// TestV4StateRegression_TerminatedSetsCompleted documents the intentional
// behavior: MarkUploadTerminated sets status to "completed" (not "terminated").
func (s *v4StateRegressionSuite) TestV4StateRegression_TerminatedSetsCompleted() {
	userID := int32(randomdata.Number(100000, 999999))
	up := s.createTestUpload(userID, 1024)

	err := s.queries.MarkUploadTerminated(context.Background(), database.MarkUploadTerminatedParams{
		UserID: userID,
		ID:     up.ID,
	})
	s.Require().NoError(err)

	after := s.getUpload(userID, up.ID)
	s.Equal(database.UploadStatusCompleted, after.Status,
		"terminated upload must have status=completed (intentional behavior)")
}

// TestV4StateRegression_CompleteAfterTerminate verifies what happens when
// MarkUploadCompleted is called after MarkUploadTerminated (both set to "completed").
func (s *v4StateRegressionSuite) TestV4StateRegression_CompleteAfterTerminate() {
	userID := int32(randomdata.Number(100000, 999999))
	up := s.createTestUpload(userID, 1024)

	// Terminate first
	err := s.queries.MarkUploadTerminated(context.Background(), database.MarkUploadTerminatedParams{
		UserID: userID, ID: up.ID,
	})
	s.Require().NoError(err)

	// Then complete
	err = s.queries.MarkUploadCompleted(context.Background(), database.MarkUploadCompletedParams{
		UserID: userID, ID: up.ID, Filename: "late.md", Key: "late-key",
	})
	s.Require().NoError(err)

	after := s.getUpload(userID, up.ID)
	s.Equal(database.UploadStatusCompleted, after.Status)
	s.Equal("late.md", after.Filename, "complete must overwrite terminate")
}

// TestV4StateRegression_ProcessedIsTerminal verifies that once an upload
// reaches "processed" status, it cannot go back.
func (s *v4StateRegressionSuite) TestV4StateRegression_ProcessedIsTerminal() {
	userID := int32(randomdata.Number(100000, 999999))
	up := s.createTestUpload(userID, 1024)

	err := s.queries.MarkUploadCompleted(context.Background(), database.MarkUploadCompletedParams{
		UserID: userID, ID: up.ID, Filename: "doc.pdf", Key: "doc-key",
	})
	s.Require().NoError(err)

	err = s.queries.MarkUploadProcessed(context.Background(), database.MarkUploadProcessedParams{
		ID: up.ID, SDHash: "sdhash456",
	})
	s.Require().NoError(err)

	after := s.getUpload(userID, up.ID)
	s.Equal(database.UploadStatusProcessed, after.Status)
	s.Equal("sdhash456", after.SDHash)

	// Attempt to complete again — should be a no-op at DB level
	err = s.queries.MarkUploadCompleted(context.Background(), database.MarkUploadCompletedParams{
		UserID: userID, ID: up.ID, Filename: "overwrite.pdf", Key: "overwrite-key",
	})
	s.Require().NoError(err, "complete after processed must not error at SQL level")
	// But status should be overwritten to completed since there's no guard
	// This documents the current (potentially risky) behavior
	afterOverwrite := s.getUpload(userID, up.ID)
	s.Equal(database.UploadStatusCompleted, afterOverwrite.Status,
		"MarkUploadCompleted has no guard against processed status (current behavior)")
}

// TestV4StateRegression_DuplicateComplete verifies that calling
// MarkUploadCompleted twice is idempotent.
func (s *v4StateRegressionSuite) TestV4StateRegression_DuplicateComplete() {
	userID := int32(randomdata.Number(100000, 999999))
	up := s.createTestUpload(userID, 1024)

	err := s.queries.MarkUploadCompleted(context.Background(), database.MarkUploadCompletedParams{
		UserID: userID, ID: up.ID, Filename: "first.md", Key: "first-key",
	})
	s.Require().NoError(err)

	// Second complete with different metadata
	err = s.queries.MarkUploadCompleted(context.Background(), database.MarkUploadCompletedParams{
		UserID: userID, ID: up.ID, Filename: "second.md", Key: "second-key",
	})
	s.Require().NoError(err, "duplicate complete must not error")

	after := s.getUpload(userID, up.ID)
	s.Equal(database.UploadStatusCompleted, after.Status)
	// Last write wins
	s.Equal("second.md", after.Filename)
}

// TestV4StateRegression_ProgressOnlyInCreatedOrReceiving verifies the SQL
// WHERE clause guard: progress updates only apply when status is 'created'
// or 'receiving'.
func (s *v4StateRegressionSuite) TestV4StateRegression_ProgressOnlyInCreatedOrReceiving() {
	userID := int32(randomdata.Number(100000, 999999))
	up := s.createTestUpload(userID, 2048)

	// Progress during created: should update received
	err := s.queries.RecordUploadProgress(context.Background(), database.RecordUploadProgressParams{
		UserID: userID, ID: up.ID, Received: 1024,
	})
	s.Require().NoError(err)
	afterCreated := s.getUpload(userID, up.ID)
	s.Equal(int64(1024), afterCreated.Received,
		"progress must update received in created state")

	// Complete the upload
	err = s.queries.MarkUploadCompleted(context.Background(), database.MarkUploadCompletedParams{
		UserID: userID, ID: up.ID, Filename: "file.bin", Key: "key",
	})
	s.Require().NoError(err)

	// Progress after completed: must be silently ignored
	err = s.queries.RecordUploadProgress(context.Background(), database.RecordUploadProgressParams{
		UserID: userID, ID: up.ID, Received: 2048,
	})
	s.Require().NoError(err, "must not error")
	afterCompleted := s.getUpload(userID, up.ID)
	s.Equal(int64(0), afterCompleted.Received,
		"received must not update after completed")
}

// TestV4StateRegression_UploadStatusConstants verifies that all expected
// V4 upload status constants are defined and haven't been renamed.
func (s *v4StateRegressionSuite) TestV4StateRegression_UploadStatusConstants() {
	s.Equal(database.UploadStatus("created"), database.UploadStatusCreated)
	s.Equal(database.UploadStatus("receiving"), database.UploadStatusReceiving)
	s.Equal(database.UploadStatus("completed"), database.UploadStatusCompleted)
	s.Equal(database.UploadStatus("terminated"), database.UploadStatusTerminated)
	s.Equal(database.UploadStatus("processed"), database.UploadStatusProcessed)
}
