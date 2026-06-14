package geopublish

import (
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/OdyseeTeam/odysee-api/apps/lbrytv/config"
	"github.com/OdyseeTeam/odysee-api/internal/monitor"
	"github.com/OdyseeTeam/odysee-api/internal/storage"
	"github.com/OdyseeTeam/odysee-api/models"
	"github.com/OdyseeTeam/odysee-api/pkg/migrator"
	"github.com/Pallinder/go-randomdata"
	tushandler "github.com/tus/tusd/v2/pkg/handler"
	"github.com/volatiletech/null"
	"github.com/volatiletech/sqlboiler/boil"

	"github.com/stretchr/testify/suite"
	"github.com/ybbus/jsonrpc/v2"
)

type v3StateRegressionSuite struct {
	suite.Suite
	db     *sql.DB
	udb    *UploadsDB
	logger monitor.ModuleLogger
}

func TestV3StateRegressionSuite(t *testing.T) {
	suite.Run(t, new(v3StateRegressionSuite))
}

func (s *v3StateRegressionSuite) SetupSuite() {
	config.Override("LbrynetServers", "")
	db, dbCleanup, err := migrator.CreateTestDB(migrator.DBConfigFromApp(config.GetDatabase()), storage.MigrationsFS)
	s.Require().NoError(err)
	s.T().Cleanup(dbCleanup)
	s.db = db
	s.logger = monitor.NewModuleLogger("test-geopublish")
	s.udb = &UploadsDB{
		db:     db,
		logger: s.logger,
	}
}

func (s *v3StateRegressionSuite) TearDownSuite() {
	config.RestoreOverridden()
}

func (s *v3StateRegressionSuite) insertTestUser(userID int) *models.User {
	s.T().Helper()
	_, err := s.db.Exec("INSERT INTO users (id) VALUES ($1) ON CONFLICT (id) DO NOTHING", userID)
	s.Require().NoError(err)
	return &models.User{ID: userID}
}

func (s *v3StateRegressionSuite) makeHook(uploadID string, size, offset int64) tushandler.HookEvent {
	return tushandler.HookEvent{
		Upload: tushandler.FileInfo{
			ID:     uploadID,
			Size:   size,
			Offset: offset,
		},
		HTTPRequest: nil,
	}
}

func (s *v3StateRegressionSuite) getUploadStatus(uploadID string) string {
	s.T().Helper()
	up, err := models.Uploads(models.UploadWhere.ID.EQ(uploadID)).One(s.db)
	s.Require().NoError(err)
	return up.Status
}

func (s *v3StateRegressionSuite) getPublishQueryStatus(uploadID string) string {
	s.T().Helper()
	pq, err := models.PublishQueries(
		models.PublishQueryWhere.UploadID.EQ(uploadID),
	).One(s.db)
	s.Require().NoError(err)
	return pq.Status
}

// --- V3 state regression tests ---

// TestV3StateRegression_CreatedToUploading verifies the normal
// created → uploading state progression.
func (s *v3StateRegressionSuite) TestV3StateRegression_CreatedToUploading() {
	uploadID := "v3reg-created-" + randomdata.Alphanumeric(32)
	user := s.insertTestUser(randomdata.Number(100000, 999999))

	hook := s.makeHook(uploadID, 1024, 0)
	err := s.udb.markUploadCreated(hook, user)
	s.Require().NoError(err)
	s.Equal(models.UploadStatusCreated, s.getUploadStatus(uploadID))

	hook.Upload.Offset = 512
	err = s.udb.markUploadProgress(hook, user)
	s.Require().NoError(err)
	s.Equal(models.UploadStatusUploading, s.getUploadStatus(uploadID))
}

// TestV3StateRegression_TerminatedNoRegression verifies that after
// termination, a progress update does not change the status back to uploading.
func (s *v3StateRegressionSuite) TestV3StateRegression_TerminatedNoRegression() {
	uploadID := "v3reg-terminated-" + randomdata.Alphanumeric(32)
	user := s.insertTestUser(randomdata.Number(100000, 999999))

	hook := s.makeHook(uploadID, 1024, 0)
	err := s.udb.markUploadCreated(hook, user)
	s.Require().NoError(err)

	err = s.udb.markUploadTerminated(hook, user)
	s.Require().NoError(err)
	s.Equal(models.UploadStatusTerminated, s.getUploadStatus(uploadID))

	// Attempt progress update after termination
	hook.Upload.Offset = 512
	err = s.udb.markUploadProgress(hook, user)
	// The progress update may succeed (it just doesn't find the right status)
	// or it may fail — either way, the status must remain terminated.
	_ = err
	s.Equal(models.UploadStatusTerminated, s.getUploadStatus(uploadID),
		"status must remain terminated after progress attempt")
}

// TestV3StateRegression_FinishedNotRegressed verifies that an upload
// marked as finished cannot be regressed by a progress update.
func (s *v3StateRegressionSuite) TestV3StateRegression_FinishedNotRegressed() {
	uploadID := "v3reg-finished-" + randomdata.Alphanumeric(32)
	user := s.insertTestUser(randomdata.Number(100000, 999999))

	// Create upload and set path to a temp file so markUploadFinished can clean it
	tmpDir := s.T().TempDir()
	tmpFile := filepath.Join(tmpDir, "test-upload.bin")
	s.Require().NoError(os.WriteFile(tmpFile, []byte("test"), 0o644))

	hook := s.makeHook(uploadID, 1024, 0)
	err := s.udb.markUploadCreated(hook, user)
	s.Require().NoError(err)

	// Manually set status to finished and path to temp file
	up, err := models.Uploads(models.UploadWhere.ID.EQ(uploadID)).One(s.db)
	s.Require().NoError(err)
	up.Status = models.UploadStatusFinished
	up.Path = tmpFile
	_, err = up.Update(s.db, boil.Whitelist(models.UploadColumns.Status, models.UploadColumns.Path))
	s.Require().NoError(err)

	// Attempt progress update — status must remain finished
	hook.Upload.Offset = 512
	err = s.udb.markUploadProgress(hook, user)
	_ = err
	s.Equal(models.UploadStatusFinished, s.getUploadStatus(uploadID),
		"status must remain finished after progress attempt")
}

// TestV3StateRegression_FailedPublishStillFinished documents the current behavior:
// when the SDK returns an error, the upload is still marked as "finished"
// while the publish query is marked as "failed".
func (s *v3StateRegressionSuite) TestV3StateRegression_FailedPublishStillFinished() {
	uploadID := "v3reg-failpub-" + randomdata.Alphanumeric(32)
	user := s.insertTestUser(randomdata.Number(100000, 999999))

	tmpDir := s.T().TempDir()
	tmpFile := filepath.Join(tmpDir, "test-upload.bin")
	s.Require().NoError(os.WriteFile(tmpFile, []byte("test data"), 0o644))

	hook := s.makeHook(uploadID, 1024, 0)
	err := s.udb.markUploadCreated(hook, user)
	s.Require().NoError(err)

	// Simulate the full processing flow manually:
	// 1. Set status to received and path
	up, err := models.Uploads(models.UploadWhere.ID.EQ(uploadID)).One(s.db)
	s.Require().NoError(err)
	up.Status = models.UploadStatusReceived
	up.Path = tmpFile
	_, err = up.Update(s.db, boil.Whitelist(models.UploadColumns.Status, models.UploadColumns.Path))
	s.Require().NoError(err)

	// 2. Create publish query in received status
	req := null.JSON{}
	rpcReq := jsonrpc.NewRequest("publish", map[string]any{"name": "test"})
	s.Require().NoError(req.Marshal(rpcReq))
	pq := &models.PublishQuery{
		UpdatedAt: null.TimeFrom(time.Now()),
		Status:    models.PublishQueryStatusReceived,
		Query:     req,
	}
	err = up.SetPublishQuery(s.db, true, pq)
	s.Require().NoError(err)

	// 3. Save a failed processing result
	sdkResp := &jsonrpc.RPCResponse{
		ID: 1,
		Error: &jsonrpc.RPCError{
			Code:    -1,
			Message: "sdk error: insufficient funds",
		},
	}
	err = s.udb.saveUploadProcessingResult(uploadID, sdkResp, "")
	s.Require().NoError(err)

	// Current behavior: upload is "finished" even though SDK returned an error
	s.Equal(models.UploadStatusFinished, s.getUploadStatus(uploadID),
		"upload must be finished even when publish query fails (current behavior)")
	s.Equal(models.PublishQueryStatusFailed, s.getPublishQueryStatus(uploadID),
		"publish query must be failed")
}

// TestV3StateRegression_DuplicateProcessingResult documents what happens
// when the result bus delivers the same result twice.
func (s *v3StateRegressionSuite) TestV3StateRegression_DuplicateProcessingResult() {
	uploadID := "v3reg-dupresult-" + randomdata.Alphanumeric(32)
	user := s.insertTestUser(randomdata.Number(100000, 999999))

	tmpDir := s.T().TempDir()
	tmpFile := filepath.Join(tmpDir, "test-upload.bin")
	s.Require().NoError(os.WriteFile(tmpFile, []byte("test data"), 0o644))

	hook := s.makeHook(uploadID, 1024, 0)
	err := s.udb.markUploadCreated(hook, user)
	s.Require().NoError(err)

	up, err := models.Uploads(models.UploadWhere.ID.EQ(uploadID)).One(s.db)
	s.Require().NoError(err)
	up.Status = models.UploadStatusReceived
	up.Path = tmpFile
	_, err = up.Update(s.db, boil.Whitelist(models.UploadColumns.Status, models.UploadColumns.Path))
	s.Require().NoError(err)

	req := null.JSON{}
	rpcReq := jsonrpc.NewRequest("publish", map[string]any{"name": "test"})
	s.Require().NoError(req.Marshal(rpcReq))
	pq := &models.PublishQuery{
		UpdatedAt: null.TimeFrom(time.Now()),
		Status:    models.PublishQueryStatusReceived,
		Query:     req,
	}
	err = up.SetPublishQuery(s.db, true, pq)
	s.Require().NoError(err)

	// First result: success
	sdkResp := &jsonrpc.RPCResponse{
		ID:     1,
		Result: json.RawMessage(`{"txid":"abc"}`),
	}
	err = s.udb.saveUploadProcessingResult(uploadID, sdkResp, "")
	s.Require().NoError(err)
	s.Equal(models.UploadStatusFinished, s.getUploadStatus(uploadID))
	s.Equal(models.PublishQueryStatusSucceeded, s.getPublishQueryStatus(uploadID))

	// Second result (duplicate from result bus):
	// After first result, the file at up.Path was deleted by markUploadFinished.
	// The second call will try to get the upload (still exists), then get the
	// publish query (still exists), and update it again.
	// The second call's markUploadFinished will try to delete the already-deleted path.
	err2 := s.udb.saveUploadProcessingResult(uploadID, sdkResp, "")
	// This may fail due to file already deleted, or succeed — either way,
	// the status must remain finished + succeeded.
	_ = err2
	s.Equal(models.UploadStatusFinished, s.getUploadStatus(uploadID),
		"status must remain finished after duplicate result")
	s.Equal(models.PublishQueryStatusSucceeded, s.getPublishQueryStatus(uploadID),
		"publish query must remain succeeded after duplicate result")
}

// TestV3StateRegression_UploadStatusConstants verifies that all expected
// upload status constants are defined and haven't been renamed or removed.
func (s *v3StateRegressionSuite) TestV3StateRegression_UploadStatusConstants() {
	s.Equal("created", models.UploadStatusCreated)
	s.Equal("uploading", models.UploadStatusUploading)
	s.Equal("received", models.UploadStatusReceived)
	s.Equal("terminated", models.UploadStatusTerminated)
	s.Equal("abandoned", models.UploadStatusAbandoned)
	s.Equal("failed", models.UploadStatusFailed)
	s.Equal("finished", models.UploadStatusFinished)
}

// TestV3StateRegression_PublishQueryStatusConstants verifies that all expected
// publish query status constants are defined.
func (s *v3StateRegressionSuite) TestV3StateRegression_PublishQueryStatusConstants() {
	s.Equal("received", models.PublishQueryStatusReceived)
	s.Equal("forwarded", models.PublishQueryStatusForwarded)
	s.Equal("failed", models.PublishQueryStatusFailed)
	s.Equal("succeeded", models.PublishQueryStatusSucceeded)
}

// TestV3StateRegression_ProgressOnNonExistentUpload verifies that
// progress update on a non-existent upload returns an error.
func (s *v3StateRegressionSuite) TestV3StateRegression_ProgressOnNonExistentUpload() {
	user := s.insertTestUser(randomdata.Number(100000, 999999))
	hook := s.makeHook("nonexistent-upload-id-"+randomdata.Alphanumeric(16), 1024, 512)

	err := s.udb.markUploadProgress(hook, user)
	s.Error(err, "progress on non-existent upload must return error")
}

// TestV3StateRegression_FailedUploadStaysFailed verifies that once an
// upload is marked as failed, progress updates don't change the status.
func (s *v3StateRegressionSuite) TestV3StateRegression_FailedUploadStaysFailed() {
	uploadID := "v3reg-failed-" + randomdata.Alphanumeric(32)
	user := s.insertTestUser(randomdata.Number(100000, 999999))

	hook := s.makeHook(uploadID, 1024, 0)
	err := s.udb.markUploadCreated(hook, user)
	s.Require().NoError(err)

	up, err := models.Uploads(models.UploadWhere.ID.EQ(uploadID)).One(s.db)
	s.Require().NoError(err)

	err = s.udb.markUploadFailed(up, "test error: enqueue failed")
	s.Require().NoError(err)
	s.Equal(models.UploadStatusFailed, s.getUploadStatus(uploadID))

	// Attempt progress update after failure
	hook.Upload.Offset = 512
	err = s.udb.markUploadProgress(hook, user)
	_ = err
	s.Equal(models.UploadStatusFailed, s.getUploadStatus(uploadID),
		"status must remain failed after progress attempt")
}
