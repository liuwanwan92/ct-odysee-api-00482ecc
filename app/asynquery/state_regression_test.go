package asynquery

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/OdyseeTeam/odysee-api/apps/lbrytv/config"
	"github.com/OdyseeTeam/odysee-api/internal/storage"
	"github.com/OdyseeTeam/odysee-api/internal/tasks"
	"github.com/OdyseeTeam/odysee-api/models"
	"github.com/OdyseeTeam/odysee-api/pkg/logging"
	"github.com/OdyseeTeam/odysee-api/pkg/logging/zapadapter"
	"github.com/OdyseeTeam/odysee-api/pkg/migrator"
	"github.com/Pallinder/go-randomdata"
	"github.com/stretchr/testify/suite"
	"github.com/volatiletech/null"
	"github.com/volatiletech/sqlboiler/boil"
	"github.com/volatiletech/sqlboiler/queries/qm"
	"github.com/ybbus/jsonrpc/v2"
)

type stateRegressionSuite struct {
	suite.Suite
	db      *sql.DB
	manager *CallManager
	logger  logging.KVLogger
}

func TestStateRegressionSuite(t *testing.T) {
	suite.Run(t, new(stateRegressionSuite))
}

func (s *stateRegressionSuite) SetupSuite() {
	config.Override("LbrynetServers", "")
	db, dbCleanup, err := migrator.CreateTestDB(migrator.DBConfigFromApp(config.GetDatabase()), storage.MigrationsFS)
	s.Require().NoError(err)
	s.T().Cleanup(dbCleanup)
	s.db = db
	s.logger = zapadapter.NewKV(nil)
	s.manager = &CallManager{
		db:     db,
		logger: s.logger,
	}
}

func (s *stateRegressionSuite) TearDownSuite() {
	config.RestoreOverridden()
}

// insertTestUser creates a user row for transactional locking in callUploadTx.
func (s *stateRegressionSuite) insertTestUser(userID int) {
	s.T().Helper()
	_, err := s.db.Exec("INSERT INTO users (id) VALUES ($1) ON CONFLICT (id) DO NOTHING", userID)
	s.Require().NoError(err)
}

// insertTestAsynquery inserts an asynquery record with the given parameters.
func (s *stateRegressionSuite) insertTestAsynquery(id, uploadID string, userID int, status string, readyToRun, fileReady bool, body *jsonrpc.RPCRequest, fileMeta *tasks.UploadMeta) *models.Asynquery {
	s.T().Helper()
	aq := &models.Asynquery{
		ID:         id,
		UserID:     userID,
		UploadID:   uploadID,
		Status:     status,
		Error:      "",
		ReadyToRun: readyToRun,
		FileReady:  fileReady,
	}
	if body != nil {
		b, err := json.Marshal(body)
		s.Require().NoError(err)
		aq.Body = null.JSONFrom(b)
	} else {
		b, _ := json.Marshal(jsonrpc.NewRequest("stream.create", map[string]any{"name": "test"}))
		aq.Body = null.JSONFrom(b)
	}
	if fileMeta != nil {
		mb, err := json.Marshal(fileMeta)
		s.Require().NoError(err)
		aq.FileMeta = null.JSONFrom(mb)
	}
	err := aq.Insert(s.db, boil.Infer())
	s.Require().NoError(err)
	return aq
}

// getAsynqueryByID reads back an asynquery by primary key.
func (s *stateRegressionSuite) getAsynqueryByID(id string) *models.Asynquery {
	s.T().Helper()
	aq, err := models.FindAsynquery(s.db, id)
	s.Require().NoError(err)
	return aq
}

// countAsynqueriesForUpload returns how many asynquery rows exist for a given upload_id + user_id.
func (s *stateRegressionSuite) countAsynqueriesForUpload(uploadID string, userID int) int {
	s.T().Helper()
	count, err := models.Asynqueries(
		models.AsynqueryWhere.UploadID.EQ(uploadID),
		models.AsynqueryWhere.UserID.EQ(userID),
	).Count(s.db)
	s.Require().NoError(err)
	return int(count)
}

func testReq() *jsonrpc.RPCRequest {
	req := jsonrpc.NewRequest("stream.create", map[string]any{
		"name":      "test-stream",
		"bid":       "0.01",
		"file_path": "https://uploads.odysee.com/v1/uploads/testuploadid123",
	})
	req.ID = 1
	return req
}

// --- handleMergeTx regression tests ---

// TestStateRegression_HandleMerge_SucceededNoRegression verifies that a
// late-arriving forklift:upload:done does not change a succeeded query.
func (s *stateRegressionSuite) TestStateRegression_HandleMerge_SucceededNoRegression() {
	uploadID := randomdata.Alphanumeric(64)
	userID := randomdata.Number(100000, 999999)
	queryID := fmt.Sprintf("test-merge-succ-%s", randomdata.Alphanumeric(16))

	s.insertTestUser(userID)
	resp, _ := json.Marshal(jsonrpc.NewRPCResponse(1, "ok"))
	aq := s.insertTestAsynquery(queryID, uploadID, userID, models.AsynqueryStatusSucceeded, true, true, testReq(), nil)
	aq.Response = null.JSONFrom(resp)
	_, err := aq.Update(s.db, boil.Infer())
	s.Require().NoError(err)

	payload := tasks.ForkliftUploadDonePayload{
		UploadID: uploadID,
		UserID:   int32(userID),
		Meta:     tasks.UploadMeta{Size: 100, FileName: "test.md", Hash: "abc", SDHash: "def"},
	}
	log := s.logger.With("test", "succeeded-no-regression")

	gotAQ, shouldFireSDK, err := s.manager.handleMergeTx(payload, log)
	s.Require().NoError(err)
	s.False(shouldFireSDK, "late merge for succeeded query must NOT fire SDK again")
	s.Equal(models.AsynqueryStatusSucceeded, gotAQ.Status, "status must remain succeeded")

	after := s.getAsynqueryByID(queryID)
	s.Equal(models.AsynqueryStatusSucceeded, after.Status)
}

// TestStateRegression_HandleMerge_DuplicateDone verifies that calling handleMergeTx
// a second time after the query has already succeeded is a no-op.
func (s *stateRegressionSuite) TestStateRegression_HandleMerge_DuplicateDone() {
	uploadID := randomdata.Alphanumeric(64)
	userID := randomdata.Number(100000, 999999)
	queryID := fmt.Sprintf("test-merge-dup-%s", randomdata.Alphanumeric(16))

	s.insertTestUser(userID)
	s.insertTestAsynquery(queryID, uploadID, userID, models.AsynqueryStatusReceived, true, false, testReq(), nil)

	payload := tasks.ForkliftUploadDonePayload{
		UploadID: uploadID,
		UserID:   int32(userID),
		Meta:     tasks.UploadMeta{Size: 100, FileName: "test.md", Hash: "abc", SDHash: "def"},
	}
	log := s.logger.With("test", "duplicate-done")

	// First call: ready_to_run=true, so shouldFireSDK=true
	_, shouldFire1, err := s.manager.handleMergeTx(payload, log)
	s.Require().NoError(err)
	s.True(shouldFire1, "first merge should fire SDK")

	// Simulate SDK completion: set status to succeeded
	after := s.getAsynqueryByID(queryID)
	after.Status = models.AsynqueryStatusSucceeded
	resp, _ := json.Marshal(jsonrpc.NewRPCResponse(1, "ok"))
	after.Response = null.JSONFrom(resp)
	_, err = after.Update(s.db, boil.Infer())
	s.Require().NoError(err)

	// Second call: should be dropped
	_, shouldFire2, err := s.manager.handleMergeTx(payload, log)
	s.Require().NoError(err)
	s.False(shouldFire2, "duplicate merge after success must NOT fire SDK")
}

// TestStateRegression_HandleMerge_DeferredFileReady verifies that when
// forklift completes before the client commits (ready_to_run=false), the merge
// stores file metadata and marks file_ready=true without firing SDK.
func (s *stateRegressionSuite) TestStateRegression_HandleMerge_DeferredFileReady() {
	uploadID := randomdata.Alphanumeric(64)
	userID := randomdata.Number(100000, 999999)
	queryID := fmt.Sprintf("test-merge-defer-%s", randomdata.Alphanumeric(16))

	s.insertTestUser(userID)
	s.insertTestAsynquery(queryID, uploadID, userID, models.AsynqueryStatusReceived, false, false, testReq(), nil)

	payload := tasks.ForkliftUploadDonePayload{
		UploadID: uploadID,
		UserID:   int32(userID),
		Meta:     tasks.UploadMeta{Size: 200, FileName: "video.mp4", Hash: "h1", SDHash: "sd1", Width: 1920, Height: 1080},
	}
	log := s.logger.With("test", "deferred-file-ready")

	gotAQ, shouldFire, err := s.manager.handleMergeTx(payload, log)
	s.Require().NoError(err)
	s.False(shouldFire, "must NOT fire SDK when ready_to_run is false")
	s.True(gotAQ.FileReady, "file_ready must be set to true")
	s.True(gotAQ.FileMeta.Valid, "file_meta must be stored")

	after := s.getAsynqueryByID(queryID)
	s.True(after.FileReady, "file_ready must persist in DB")
	s.True(after.FileMeta.Valid, "file_meta must persist in DB")
	s.Equal(models.AsynqueryStatusReceived, after.Status, "status must remain received")
	s.False(after.ReadyToRun, "ready_to_run must still be false")

	var meta tasks.UploadMeta
	s.Require().NoError(json.Unmarshal(after.FileMeta.JSON, &meta))
	s.Equal(uint64(200), meta.Size)
	s.Equal("video.mp4", meta.FileName)
}

// TestStateRegression_HandleMerge_DeferredThenCommit verifies the full
// "forklift finishes first, then client commits" flow: merge stores file_ready,
// then callUploadTx sees ready_to_run=false, sets it to true, and shouldEnqueue=true.
func (s *stateRegressionSuite) TestStateRegression_HandleMerge_DeferredThenCommit() {
	uploadID := randomdata.Alphanumeric(64)
	userID := randomdata.Number(100000, 999999)
	queryID := fmt.Sprintf("test-defer-then-commit-%s", randomdata.Alphanumeric(16))

	s.insertTestUser(userID)
	s.insertTestAsynquery(queryID, uploadID, userID, models.AsynqueryStatusReceived, false, false, testReq(), nil)

	// Step 1: forklift finishes first
	payload := tasks.ForkliftUploadDonePayload{
		UploadID: uploadID,
		UserID:   int32(userID),
		Meta:     tasks.UploadMeta{Size: 100, FileName: "test.md", Hash: "abc", SDHash: "def"},
	}
	log := s.logger.With("test", "deferred-then-commit")

	_, shouldFire, err := s.manager.handleMergeTx(payload, log)
	s.Require().NoError(err)
	s.False(shouldFire)

	// Step 2: client commits (deferRun=false)
	aq, shouldEnqueue, err := s.manager.callUploadTx(userID, uploadID, false, testReq())
	s.Require().NoError(err)
	s.True(shouldEnqueue, "must enqueue when both ready_to_run and file_ready become true")
	s.True(aq.ReadyToRun, "ready_to_run must be true after commit")

	after := s.getAsynqueryByID(queryID)
	s.True(after.ReadyToRun)
	s.True(after.FileReady)
	s.Equal(models.AsynqueryStatusReceived, after.Status)
}

// TestStateRegression_HandleMerge_CommitBeforeForklift verifies the normal
// "client commits first, then forklift finishes" flow: callUploadTx sets
// ready_to_run=true (no file_ready yet, so shouldEnqueue=false), then merge
// sees ready_to_run=true and returns shouldFireSDK=true.
func (s *stateRegressionSuite) TestStateRegression_HandleMerge_CommitBeforeForklift() {
	uploadID := randomdata.Alphanumeric(64)
	userID := randomdata.Number(100000, 999999)

	s.insertTestUser(userID)

	// Step 1: client commits first (no prior asynquery for this upload)
	aq, shouldEnqueue, err := s.manager.callUploadTx(userID, uploadID, false, testReq())
	s.Require().NoError(err)
	s.False(shouldEnqueue, "no enqueue when file_ready is not yet set")
	s.True(aq.ReadyToRun, "ready_to_run must be true")
	s.Equal(models.AsynqueryStatusReceived, aq.Status)

	// Step 2: forklift finishes
	payload := tasks.ForkliftUploadDonePayload{
		UploadID: uploadID,
		UserID:   int32(userID),
		Meta:     tasks.UploadMeta{Size: 100, FileName: "test.md", Hash: "abc", SDHash: "def"},
	}
	log := s.logger.With("test", "commit-before-forklift")

	gotAQ, shouldFire, err := s.manager.handleMergeTx(payload, log)
	s.Require().NoError(err)
	s.True(shouldFire, "must fire SDK when ready_to_run is already true")
	s.Equal(models.AsynqueryStatusReceived, gotAQ.Status)
}

// --- callUploadTx regression tests ---

// TestStateRegression_CallUpload_IdempotentRecommit verifies that calling
// callUploadTx twice for the same upload (when already received+ready_to_run)
// is a no-op: no duplicate records, no re-enqueue.
func (s *stateRegressionSuite) TestStateRegression_CallUpload_IdempotentRecommit() {
	uploadID := randomdata.Alphanumeric(64)
	userID := randomdata.Number(100000, 999999)

	s.insertTestUser(userID)

	// First call: creates the record
	_, _, err := s.manager.callUploadTx(userID, uploadID, false, testReq())
	s.Require().NoError(err)
	s.Equal(1, s.countAsynqueriesForUpload(uploadID, userID))

	// Second call: should be idempotent
	aq, shouldEnqueue, err := s.manager.callUploadTx(userID, uploadID, false, testReq())
	s.Require().NoError(err)
	s.False(shouldEnqueue, "idempotent recommit must NOT re-enqueue")
	s.Equal(models.AsynqueryStatusReceived, aq.Status)
	s.True(aq.ReadyToRun)

	// No duplicate records
	s.Equal(1, s.countAsynqueriesForUpload(uploadID, userID))
}

// TestStateRegression_CallUpload_RetryAfterFailed verifies that when a
// previous query for the same upload has failed, a new callUploadTx creates
// a fresh record in received status.
func (s *stateRegressionSuite) TestStateRegression_CallUpload_RetryAfterFailed() {
	uploadID := randomdata.Alphanumeric(64)
	userID := randomdata.Number(100000, 999999)
	oldQueryID := fmt.Sprintf("test-failed-old-%s", randomdata.Alphanumeric(16))

	s.insertTestUser(userID)
	s.insertTestAsynquery(oldQueryID, uploadID, userID, models.AsynqueryStatusFailed, true, true, testReq(), nil)

	aq, shouldEnqueue, err := s.manager.callUploadTx(userID, uploadID, false, testReq())
	s.Require().NoError(err)
	s.NotEqual(oldQueryID, aq.ID, "must create a new record after failure")
	s.Equal(models.AsynqueryStatusReceived, aq.Status)
	s.True(aq.ReadyToRun)
	// New records created via callUploadTx are NOT enqueued by the tx itself
	// (the caller Call() handles enqueue separately).
	s.False(shouldEnqueue)

	// Two records now: old failed + new received
	s.Equal(2, s.countAsynqueriesForUpload(uploadID, userID))
}

// TestStateRegression_CallUpload_LateDeferNoOp verifies that calling
// callUploadTx with deferRun=true after the query is already received+ready
// is a no-op.
func (s *stateRegressionSuite) TestStateRegression_CallUpload_LateDeferNoOp() {
	uploadID := randomdata.Alphanumeric(64)
	userID := randomdata.Number(100000, 999999)
	queryID := fmt.Sprintf("test-late-defer-%s", randomdata.Alphanumeric(16))

	s.insertTestUser(userID)
	s.insertTestAsynquery(queryID, uploadID, userID, models.AsynqueryStatusReceived, true, false, testReq(), nil)

	aq, shouldEnqueue, err := s.manager.callUploadTx(userID, uploadID, true, testReq())
	s.Require().NoError(err)
	s.False(shouldEnqueue, "late defer must NOT enqueue")
	s.Equal(queryID, aq.ID, "must return existing record")
	s.True(aq.ReadyToRun, "ready_to_run must remain true")

	after := s.getAsynqueryByID(queryID)
	s.Equal(models.AsynqueryStatusReceived, after.Status)
	s.True(after.ReadyToRun)
}

// TestStateRegression_CallUpload_NoPriorQuery verifies the first-time
// commit scenario: no existing asynquery for the upload creates a new record.
func (s *stateRegressionSuite) TestStateRegression_CallUpload_NoPriorQuery() {
	uploadID := randomdata.Alphanumeric(64)
	userID := randomdata.Number(100000, 999999)

	s.insertTestUser(userID)

	aq, shouldEnqueue, err := s.manager.callUploadTx(userID, uploadID, false, testReq())
	s.Require().NoError(err)
	s.False(shouldEnqueue, "new record should not be enqueued by tx itself")
	s.Equal(models.AsynqueryStatusReceived, aq.Status)
	s.True(aq.ReadyToRun)
	s.Equal(uploadID, aq.UploadID)
	s.Equal(userID, aq.UserID)

	s.Equal(1, s.countAsynqueriesForUpload(uploadID, userID))
}

// --- finalizeQueryRecord regression tests ---

// TestStateRegression_Finalize_SucceededThenMergeNoRegression verifies that
// after finalizeQueryRecord sets status to succeeded, a subsequent
// handleMergeTx does not regress the state.
func (s *stateRegressionSuite) TestStateRegression_Finalize_SucceededThenMergeNoRegression() {
	uploadID := randomdata.Alphanumeric(64)
	userID := randomdata.Number(100000, 999999)
	queryID := fmt.Sprintf("test-fin-merge-%s", randomdata.Alphanumeric(16))

	s.insertTestUser(userID)
	s.insertTestAsynquery(queryID, uploadID, userID, models.AsynqueryStatusReceived, true, true, testReq(), nil)

	// Finalize as succeeded
	resp := &jsonrpc.RPCResponse{
		ID:     1,
		Result: json.RawMessage(`{"txid":"abc123"}`),
	}
	ctx := logging.AddToContext(context.Background(), s.logger)
	err := s.manager.finalizeQueryRecord(ctx, queryID, resp, "")
	s.Require().NoError(err)

	after := s.getAsynqueryByID(queryID)
	s.Equal(models.AsynqueryStatusSucceeded, after.Status)

	// Now simulate a late forklift:upload:done
	payload := tasks.ForkliftUploadDonePayload{
		UploadID: uploadID,
		UserID:   int32(userID),
		Meta:     tasks.UploadMeta{Size: 100, FileName: "test.md", Hash: "abc", SDHash: "def"},
	}
	log := s.logger.With("test", "finalize-then-merge")

	_, shouldFire, mergeErr := s.manager.handleMergeTx(payload, log)
	s.Require().NoError(mergeErr)
	s.False(shouldFire, "late merge must NOT fire SDK after finalization")

	final := s.getAsynqueryByID(queryID)
	s.Equal(models.AsynqueryStatusSucceeded, final.Status, "status must remain succeeded after late merge")
}

// TestStateRegression_Finalize_FailedLocksIn verifies that a failed
// finalization locks in the failed status and stores the error.
func (s *stateRegressionSuite) TestStateRegression_Finalize_FailedLocksIn() {
	uploadID := randomdata.Alphanumeric(64)
	userID := randomdata.Number(100000, 999999)
	queryID := fmt.Sprintf("test-fin-fail-%s", randomdata.Alphanumeric(16))

	s.insertTestUser(userID)
	s.insertTestAsynquery(queryID, uploadID, userID, models.AsynqueryStatusReceived, true, true, testReq(), nil)

	ctx := logging.AddToContext(context.Background(), s.logger)
	err := s.manager.finalizeQueryRecord(ctx, queryID, nil, "sdk call failed: connection timeout")
	s.Require().NoError(err)

	after := s.getAsynqueryByID(queryID)
	s.Equal(models.AsynqueryStatusFailed, after.Status)
	s.Equal("sdk call failed: connection timeout", after.Error)
}

// TestStateRegression_CallUpload_DeferCreatesDraft verifies that callUploadTx
// with deferRun=true creates a record with ready_to_run=false.
func (s *stateRegressionSuite) TestStateRegression_CallUpload_DeferCreatesDraft() {
	uploadID := randomdata.Alphanumeric(64)
	userID := randomdata.Number(100000, 999999)

	s.insertTestUser(userID)

	aq, shouldEnqueue, err := s.manager.callUploadTx(userID, uploadID, true, testReq())
	s.Require().NoError(err)
	s.False(shouldEnqueue, "deferred commit must NOT enqueue")
	s.False(aq.ReadyToRun, "deferred commit must have ready_to_run=false")
	s.Equal(models.AsynqueryStatusReceived, aq.Status)

	after := s.getAsynqueryByID(aq.ID)
	s.False(after.ReadyToRun)
}

// TestStateRegression_HandleMerge_FailedQueryGetsLateMerge documents the
// current (potentially buggy) behavior: a failed query receiving a late
// forklift:upload:done will return shouldFireSDK=true because handleMergeTx
// only drops duplicates for status==succeeded.
func (s *stateRegressionSuite) TestStateRegression_HandleMerge_FailedQueryGetsLateMerge() {
	uploadID := randomdata.Alphanumeric(64)
	userID := randomdata.Number(100000, 999999)
	queryID := fmt.Sprintf("test-fail-merge-%s", randomdata.Alphanumeric(16))

	s.insertTestUser(userID)
	s.insertTestAsynquery(queryID, uploadID, userID, models.AsynqueryStatusFailed, true, true, testReq(), nil)

	payload := tasks.ForkliftUploadDonePayload{
		UploadID: uploadID,
		UserID:   int32(userID),
		Meta:     tasks.UploadMeta{Size: 100, FileName: "test.md", Hash: "abc", SDHash: "def"},
	}
	log := s.logger.With("test", "failed-late-merge")

	_, shouldFire, err := s.manager.handleMergeTx(payload, log)
	s.Require().NoError(err)
	// CURRENT BEHAVIOR: handleMergeTx only drops duplicates for succeeded status.
	// A failed query will proceed to fire SDK again. This is locked in as current behavior.
	s.True(shouldFire, "current behavior: late merge for failed query proceeds to fire SDK")
}

// TestStateRegression_ConcurrentUploadCommitAndMerge tests the scenario where
// callUploadTx and handleMergeTx happen concurrently for the same upload.
// Both use SELECT FOR UPDATE, so they should serialize correctly.
func (s *stateRegressionSuite) TestStateRegression_ConcurrentUploadCommitAndMerge() {
	uploadID := randomdata.Alphanumeric(64)
	userID := randomdata.Number(100000, 999999)

	s.insertTestUser(userID)

	// First create a deferred query (ready_to_run=false)
	queryID := fmt.Sprintf("test-concurrent-%s", randomdata.Alphanumeric(16))
	s.insertTestAsynquery(queryID, uploadID, userID, models.AsynqueryStatusReceived, false, false, testReq(), nil)

	// Run callUploadTx (commit) and handleMergeTx (forklift done) in parallel
	type mergeResult struct {
		aq          *models.Asynquery
		shouldFire  bool
		err         error
	}
	type commitResult struct {
		aq            *models.Asynquery
		shouldEnqueue bool
		err           error
	}

	mergeCh := make(chan mergeResult, 1)
	commitCh := make(chan commitResult, 1)

	payload := tasks.ForkliftUploadDonePayload{
		UploadID: uploadID,
		UserID:   int32(userID),
		Meta:     tasks.UploadMeta{Size: 100, FileName: "test.md", Hash: "abc", SDHash: "def"},
	}
	log := s.logger.With("test", "concurrent")

	go func() {
		aq, shouldFire, err := s.manager.handleMergeTx(payload, log)
		mergeCh <- mergeResult{aq, shouldFire, err}
	}()

	go func() {
		aq, shouldEnqueue, err := s.manager.callUploadTx(userID, uploadID, false, testReq())
		commitCh <- commitResult{aq, shouldEnqueue, err}
	}()

	mr := <-mergeCh
	cr := <-commitCh

	s.Require().NoError(mr.err, "merge must not error")
	s.Require().NoError(cr.err, "commit must not error")

	// After both complete, the final state must be consistent:
	// - ready_to_run = true (from commit)
	// - file_ready = true (from merge)
	// - Either the merge or the commit triggered enqueue
	after, err := models.Asynqueries(
		models.AsynqueryWhere.UploadID.EQ(uploadID),
		models.AsynqueryWhere.UserID.EQ(userID),
		qm.OrderBy(models.AsynqueryColumns.CreatedAt+" DESC"),
	).One(s.db)
	s.Require().NoError(err)
	s.True(after.ReadyToRun, "ready_to_run must be true after both operations")
	s.True(after.FileReady, "file_ready must be true after both operations")
	s.Equal(models.AsynqueryStatusReceived, after.Status)

	// Exactly one of them should have triggered enqueue
	s.True(mr.shouldFire || cr.shouldEnqueue, "at least one must trigger SDK execution")
}
