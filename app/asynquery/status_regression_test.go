package asynquery

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/OdyseeTeam/odysee-api/app/auth"
	"github.com/OdyseeTeam/odysee-api/app/query"
	"github.com/OdyseeTeam/odysee-api/internal/storage"
	"github.com/OdyseeTeam/odysee-api/internal/tasks"
	"github.com/OdyseeTeam/odysee-api/models"
	"github.com/OdyseeTeam/odysee-api/pkg/logging"
	"github.com/OdyseeTeam/odysee-api/pkg/logging/zapadapter"
	"github.com/OdyseeTeam/odysee-api/pkg/migrator"

	"github.com/Pallinder/go-randomdata"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/suite"
	"github.com/volatiletech/null"
	"github.com/volatiletech/sqlboiler/boil"
	"github.com/ybbus/jsonrpc/v2"
)

type statusRegressionSuite struct {
	suite.Suite

	db      *sql.DB
	cleanup migrator.TestDBCleanup
	manager *CallManager
	logger  logging.KVLogger
	userID  int
}

func TestStatusRegressionSuite(t *testing.T) {
	suite.Run(t, new(statusRegressionSuite))
}

func (s *statusRegressionSuite) SetupSuite() {
	db, cleanup, err := migrator.CreateTestDB(migrator.DefaultDBConfig(), storage.MigrationsFS)
	s.Require().NoError(err)
	s.db = db
	s.cleanup = cleanup
	storage.SetDB(db)

	s.logger = zapadapter.NewKV(nil)
	s.manager = &CallManager{db: db, logger: s.logger}

	s.userID = rand.Intn(899999) + 100000
	u := &models.User{ID: s.userID}
	s.Require().NoError(u.Insert(db, boil.Infer()))
}

func (s *statusRegressionSuite) TearDownSuite() {
	s.Require().NoError(s.cleanup())
}

func (s *statusRegressionSuite) ctx() context.Context {
	return logging.AddToContext(context.Background(), s.logger)
}

func (s *statusRegressionSuite) newRequest() *jsonrpc.RPCRequest {
	return jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
		"name":      fmt.Sprintf("test-%s", randomdata.Alphanumeric(8)),
		"title":     "Test",
		"bid":       "0.01",
		FilePathParam: fmt.Sprintf("https://uploads.odysee.com/v1/uploads/%s", randomdata.Alphanumeric(64)),
	})
}

func (s *statusRegressionSuite) insertQuery(uploadID string, status string, readyToRun bool) *models.Asynquery {
	req := s.newRequest()
	aq, err := s.manager.createQueryRecord(s.db, queryParams{
		userID:     s.userID,
		uploadID:   uploadID,
		readyToRun: readyToRun,
	}, req)
	s.Require().NoError(err)

	if status != models.AsynqueryStatusReceived {
		aq.Status = status
		aq.UpdatedAt = null.TimeFrom(time.Now())
		_, err = aq.Update(s.db, boil.Whitelist(
			models.AsynqueryColumns.Status,
			models.AsynqueryColumns.UpdatedAt,
		))
		s.Require().NoError(err)
	}
	return aq
}

// ---------------------------------------------------------------------------
// finalizeQueryRecord tests
// ---------------------------------------------------------------------------

func (s *statusRegressionSuite) TestFinalizeQueryRecord_SucceededOverwritesReceived() {
	uploadID := randomdata.Alphanumeric(64)
	aq := s.insertQuery(uploadID, models.AsynqueryStatusReceived, true)

	resp := &jsonrpc.RPCResponse{Result: map[string]any{"txid": "abc"}}
	err := s.manager.finalizeQueryRecord(s.ctx(), aq.ID, resp, "")
	s.Require().NoError(err)

	s.Require().NoError(aq.Reload(s.db))
	s.Equal(models.AsynqueryStatusSucceeded, aq.Status)
}

func (s *statusRegressionSuite) TestFinalizeQueryRecord_FailedSetsStatus() {
	uploadID := randomdata.Alphanumeric(64)
	aq := s.insertQuery(uploadID, models.AsynqueryStatusReceived, true)

	err := s.manager.finalizeQueryRecord(s.ctx(), aq.ID, nil, "sdk connection refused")
	s.Require().NoError(err)

	s.Require().NoError(aq.Reload(s.db))
	s.Equal(models.AsynqueryStatusFailed, aq.Status)
	s.Equal("sdk connection refused", aq.Error)
}

// TestFinalizeQueryRecord_NoStatusGuard documents that a retry calling
// finalizeQueryRecord after success can overwrite 'succeeded' with 'failed'.
func (s *statusRegressionSuite) TestFinalizeQueryRecord_NoStatusGuard() {
	uploadID := randomdata.Alphanumeric(64)
	aq := s.insertQuery(uploadID, models.AsynqueryStatusReceived, true)

	resp := &jsonrpc.RPCResponse{Result: map[string]any{"txid": "abc"}}
	s.Require().NoError(s.manager.finalizeQueryRecord(s.ctx(), aq.ID, resp, ""))
	s.Require().NoError(aq.Reload(s.db))
	s.Equal(models.AsynqueryStatusSucceeded, aq.Status)

	err := s.manager.finalizeQueryRecord(s.ctx(), aq.ID, nil, "late retry error")
	s.NoError(err, "finalizeQueryRecord has no guard against overwriting a succeeded record")

	s.Require().NoError(aq.Reload(s.db))
	s.Equal(models.AsynqueryStatusFailed, aq.Status,
		"status REGRESSED from 'succeeded' to 'failed' — no guard on finalizeQueryRecord")
	s.Equal("late retry error", aq.Error)
}

func (s *statusRegressionSuite) TestFinalizeQueryRecord_Concurrent() {
	uploadID := randomdata.Alphanumeric(64)
	aq := s.insertQuery(uploadID, models.AsynqueryStatusReceived, true)

	const iterations = 20
	for i := 0; i < iterations; i++ {
		aq.Status = models.AsynqueryStatusReceived
		aq.UpdatedAt = null.TimeFrom(time.Now())
		_, err := aq.Update(s.db, boil.Whitelist(
			models.AsynqueryColumns.Status,
			models.AsynqueryColumns.UpdatedAt,
		))
		s.Require().NoError(err)

		var wg sync.WaitGroup
		var errSuccess, errFail error

		wg.Add(2)
		go func() {
			defer wg.Done()
			resp := &jsonrpc.RPCResponse{Result: "ok"}
			errSuccess = s.manager.finalizeQueryRecord(s.ctx(), aq.ID, resp, "")
		}()
		go func() {
			defer wg.Done()
			errFail = s.manager.finalizeQueryRecord(s.ctx(), aq.ID, nil, "error")
		}()
		wg.Wait()

		s.NoError(errSuccess, "concurrent success finalize must not error")
		s.NoError(errFail, "concurrent fail finalize must not error")

		s.Require().NoError(aq.Reload(s.db))
		s.Contains(
			[]string{models.AsynqueryStatusSucceeded, models.AsynqueryStatusFailed},
			aq.Status,
			"final status must be one of the two competing values (last writer wins)",
		)
	}
}

// ---------------------------------------------------------------------------
// handleMergeTx tests
// ---------------------------------------------------------------------------

func (s *statusRegressionSuite) TestHandleMergeTx_DropsAlreadySucceeded() {
	uploadID := randomdata.Alphanumeric(64)
	aq := s.insertQuery(uploadID, models.AsynqueryStatusSucceeded, true)

	payload := tasks.ForkliftUploadDonePayload{
		UploadID: uploadID,
		UserID:   int32(s.userID),
		Meta:     tasks.UploadMeta{SDHash: "sd1", FileName: "f.mp4"},
	}
	result, shouldFire, err := s.manager.handleMergeTx(payload, s.logger)
	s.Require().NoError(err)
	s.False(shouldFire, "handleMergeTx must NOT fire SDK for already-succeeded queries")
	s.Equal(aq.ID, result.ID)
}

func (s *statusRegressionSuite) TestHandleMergeTx_ProcessesReceivedReadyToRun() {
	uploadID := randomdata.Alphanumeric(64)
	s.insertQuery(uploadID, models.AsynqueryStatusReceived, true)

	payload := tasks.ForkliftUploadDonePayload{
		UploadID: uploadID,
		UserID:   int32(s.userID),
		Meta:     tasks.UploadMeta{SDHash: "sd2", FileName: "f.mp4"},
	}
	_, shouldFire, err := s.manager.handleMergeTx(payload, s.logger)
	s.Require().NoError(err)
	s.True(shouldFire, "handleMergeTx must fire SDK for received+readyToRun queries")
}

func (s *statusRegressionSuite) TestHandleMergeTx_StoresFileMetaWhenNotReady() {
	uploadID := randomdata.Alphanumeric(64)
	aq := s.insertQuery(uploadID, models.AsynqueryStatusReceived, false)

	meta := tasks.UploadMeta{SDHash: "sd3", FileName: "video.mp4", Size: 4096}
	payload := tasks.ForkliftUploadDonePayload{
		UploadID: uploadID,
		UserID:   int32(s.userID),
		Meta:     meta,
	}
	result, shouldFire, err := s.manager.handleMergeTx(payload, s.logger)
	s.Require().NoError(err)
	s.False(shouldFire, "handleMergeTx must NOT fire SDK when readyToRun is false")

	s.Require().NoError(aq.Reload(s.db))
	s.True(aq.FileReady, "file_ready should be set to true")
	s.True(aq.FileMeta.Valid, "file_meta should be stored")
	s.Equal(result.ID, aq.ID)

	var storedMeta tasks.UploadMeta
	s.Require().NoError(json.Unmarshal(aq.FileMeta.JSON, &storedMeta))
	s.Equal("sd3", storedMeta.SDHash)
	s.Equal("video.mp4", storedMeta.FileName)
}

// TestHandleMergeTx_NoGuardForFailed documents that handleMergeTx has
// no guard for 'failed' status — a retry of forklift:upload:done can
// re-trigger SDK calls for an already-failed query.
func (s *statusRegressionSuite) TestHandleMergeTx_NoGuardForFailed() {
	uploadID := randomdata.Alphanumeric(64)
	s.insertQuery(uploadID, models.AsynqueryStatusFailed, true)

	payload := tasks.ForkliftUploadDonePayload{
		UploadID: uploadID,
		UserID:   int32(s.userID),
		Meta:     tasks.UploadMeta{SDHash: "retry-sd"},
	}
	_, shouldFire, err := s.manager.handleMergeTx(payload, s.logger)
	s.Require().NoError(err)
	s.True(shouldFire,
		"handleMergeTx fires SDK even for 'failed' queries — "+
			"only 'succeeded' is guarded")
}

// ---------------------------------------------------------------------------
// callUploadTx tests
// ---------------------------------------------------------------------------

func (s *statusRegressionSuite) TestCallUploadTx_Idempotent() {
	uploadID := randomdata.Alphanumeric(64)
	req := s.newRequest()

	aq1, _, err := s.manager.callUploadTx(s.userID, uploadID, false, req)
	s.Require().NoError(err)

	aq2, _, err := s.manager.callUploadTx(s.userID, uploadID, false, req)
	s.Require().NoError(err)

	s.Equal(aq1.ID, aq2.ID, "duplicate callUploadTx must return the same record")
}

func (s *statusRegressionSuite) TestCallUploadTx_FailedAllowsRetry() {
	uploadID := randomdata.Alphanumeric(64)
	aq := s.insertQuery(uploadID, models.AsynqueryStatusFailed, true)

	req := s.newRequest()
	newAq, _, err := s.manager.callUploadTx(s.userID, uploadID, false, req)
	s.Require().NoError(err)
	s.NotEqual(aq.ID, newAq.ID, "callUploadTx must create a NEW record when previous one failed")
	s.Equal(models.AsynqueryStatusReceived, newAq.Status)
}

func (s *statusRegressionSuite) TestCallUploadTx_SucceededIsNoOp() {
	uploadID := randomdata.Alphanumeric(64)
	aq := s.insertQuery(uploadID, models.AsynqueryStatusSucceeded, true)

	req := s.newRequest()
	result, shouldEnqueue, err := s.manager.callUploadTx(s.userID, uploadID, false, req)
	s.Require().NoError(err)
	s.Equal(aq.ID, result.ID, "callUploadTx returns existing record for succeeded queries")
	s.False(shouldEnqueue, "must not enqueue for succeeded queries")
}

// ---------------------------------------------------------------------------
// HTTP polling contract tests
// ---------------------------------------------------------------------------

type pollingSuite struct {
	suite.Suite

	db      *sql.DB
	cleanup migrator.TestDBCleanup
	manager *CallManager
	logger  logging.KVLogger
	handler QueryHandler
	router  *mux.Router
	userID  int
}

func TestPollingSuite(t *testing.T) {
	suite.Run(t, new(pollingSuite))
}

func (s *pollingSuite) SetupSuite() {
	db, cleanup, err := migrator.CreateTestDB(migrator.DefaultDBConfig(), storage.MigrationsFS)
	s.Require().NoError(err)
	s.db = db
	s.cleanup = cleanup
	storage.SetDB(db)

	s.logger = zapadapter.NewKV(nil)
	s.manager = &CallManager{db: db, logger: s.logger}

	s.userID = rand.Intn(899999) + 100000
	u := &models.User{ID: s.userID}
	s.Require().NoError(u.Insert(db, boil.Infer()))

	s.handler = QueryHandler{
		callManager: s.manager,
		logger:      s.logger,
	}

	s.router = mux.NewRouter()
	s.router.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			user := &models.User{ID: s.userID}
			cu := auth.NewCurrentUser(user, "", nil, nil)
			ctx := auth.AttachCurrentUser(r.Context(), cu)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	})
	s.router.HandleFunc("/q/{id}", s.handler.Get).Methods("GET")
}

func (s *pollingSuite) TearDownSuite() {
	s.Require().NoError(s.cleanup())
}

func (s *pollingSuite) insertQueryWithStatus(status string, response *jsonrpc.RPCResponse, errMsg string) *models.Asynquery {
	uploadID := randomdata.Alphanumeric(64)
	req := jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
		"name":      fmt.Sprintf("poll-test-%s", randomdata.Alphanumeric(8)),
		FilePathParam: "https://uploads.odysee.com/v1/uploads/" + uploadID,
	})
	aq, err := s.manager.createQueryRecord(s.db, queryParams{
		userID:     s.userID,
		uploadID:   uploadID,
		readyToRun: true,
	}, req)
	s.Require().NoError(err)

	aq.Status = status
	aq.Error = errMsg
	aq.UpdatedAt = null.TimeFrom(time.Now())
	if response != nil {
		jr := null.JSON{}
		s.Require().NoError(jr.Marshal(response))
		aq.Response = jr
	}
	_, err = aq.Update(s.db, boil.Infer())
	s.Require().NoError(err)
	return aq
}

func (s *pollingSuite) poll(queryID string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/q/"+queryID, nil)
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, req)
	return rec
}

// TestPollingSemantics_ReceivedReturns204 locks the client contract:
// a query in 'received' state returns 204 No Content.
func (s *pollingSuite) TestPollingSemantics_ReceivedReturns204() {
	aq := s.insertQueryWithStatus(models.AsynqueryStatusReceived, nil, "")
	rec := s.poll(aq.ID)
	s.Equal(http.StatusNoContent, rec.Code)
}

func (s *pollingSuite) TestPollingSemantics_PreparingReturns204() {
	aq := s.insertQueryWithStatus(models.AsynqueryStatusPreparing, nil, "")
	rec := s.poll(aq.ID)
	s.Equal(http.StatusNoContent, rec.Code)
}

func (s *pollingSuite) TestPollingSemantics_ForwardedReturns204() {
	aq := s.insertQueryWithStatus(models.AsynqueryStatusForwarded, nil, "")
	rec := s.poll(aq.ID)
	s.Equal(http.StatusNoContent, rec.Code)
}

func (s *pollingSuite) TestPollingSemantics_SucceededReturns200WithBody() {
	sdkResp := &jsonrpc.RPCResponse{
		JSONRPC: "2.0",
		Result:  map[string]any{"txid": "abc123"},
	}
	aq := s.insertQueryWithStatus(models.AsynqueryStatusSucceeded, sdkResp, "")
	rec := s.poll(aq.ID)
	s.Equal(http.StatusOK, rec.Code)
	s.NotEmpty(rec.Body.String(), "succeeded response must include the SDK response body")
}

func (s *pollingSuite) TestPollingSemantics_FailedWithResponseReturns200() {
	sdkResp := &jsonrpc.RPCResponse{
		JSONRPC: "2.0",
		Error:   &jsonrpc.RPCError{Code: -32000, Message: "claim not found"},
	}
	aq := s.insertQueryWithStatus(models.AsynqueryStatusFailed, sdkResp, "claim not found")
	rec := s.poll(aq.ID)
	s.Equal(http.StatusOK, rec.Code)
	s.NotEmpty(rec.Body.String())
}

func (s *pollingSuite) TestPollingSemantics_FailedNoResponseReturns200() {
	aq := s.insertQueryWithStatus(models.AsynqueryStatusFailed, nil, "network timeout")
	rec := s.poll(aq.ID)
	s.Equal(http.StatusOK, rec.Code)
}

func (s *pollingSuite) TestPollingSemantics_NotFoundReturns404() {
	rec := s.poll("nonexistent-query-id")
	s.Equal(http.StatusNotFound, rec.Code)
}

func (s *pollingSuite) TestPollingSemantics_WrongUserReturns404() {
	otherUserID := s.userID + 1
	otherUser := &models.User{ID: otherUserID}
	s.Require().NoError(otherUser.Insert(s.db, boil.Infer()))

	uploadID := randomdata.Alphanumeric(64)
	req := jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
		"name":      "other-user-test",
		FilePathParam: "https://uploads.odysee.com/v1/uploads/" + uploadID,
	})
	aq, err := s.manager.createQueryRecord(s.db, queryParams{
		userID:     otherUserID,
		uploadID:   uploadID,
		readyToRun: true,
	}, req)
	s.Require().NoError(err)

	rec := s.poll(aq.ID)
	s.Equal(http.StatusNotFound, rec.Code,
		"polling another user's query must return 404")
}
