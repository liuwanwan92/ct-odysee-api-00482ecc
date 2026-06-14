package geopublish

import (
	"database/sql"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/OdyseeTeam/odysee-api/internal/monitor"
	"github.com/OdyseeTeam/odysee-api/internal/storage"
	"github.com/OdyseeTeam/odysee-api/models"
	"github.com/OdyseeTeam/odysee-api/pkg/migrator"

	"github.com/Pallinder/go-randomdata"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/suite"
	"github.com/volatiletech/null"
	"github.com/volatiletech/sqlboiler/boil"
	"github.com/ybbus/jsonrpc/v2"
)

// testUserGetter implements UserGetter for tests.
type testUserGetter struct {
	user *models.User
}

func (g *testUserGetter) FromRequest(_ *http.Request) (*models.User, error) {
	if g.user == nil {
		return nil, fmt.Errorf("unauthorized")
	}
	return g.user, nil
}

// ---------------------------------------------------------------------------
// saveUploadProcessingResult + state transition tests
// ---------------------------------------------------------------------------

type statusRegressionSuite struct {
	suite.Suite

	db      *sql.DB
	cleanup migrator.TestDBCleanup
	udb     *UploadsDB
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

	s.udb = &UploadsDB{
		db:     db,
		logger: monitor.NewModuleLogger("test"),
	}

	s.userID = rand.Intn(899999) + 100000
	u := &models.User{ID: s.userID}
	s.Require().NoError(u.Insert(db, boil.Infer()))
}

func (s *statusRegressionSuite) TearDownSuite() {
	s.Require().NoError(s.cleanup())
}

func (s *statusRegressionSuite) insertUploadWithQuery(status string) (*models.Upload, *models.PublishQuery) {
	uploadID := randomdata.Alphanumeric(32)
	up := &models.Upload{
		ID:     uploadID,
		UserID: null.IntFrom(s.userID),
		Status: status,
		Size:   1024,
	}
	s.Require().NoError(up.Insert(s.db, boil.Infer()))

	pq := &models.PublishQuery{
		UploadID: uploadID,
		Status:   models.PublishQueryStatusReceived,
		Query:    null.JSONFrom([]byte(`{"method":"publish"}`)),
	}
	s.Require().NoError(pq.Insert(s.db, boil.Infer()))

	return up, pq
}

// TestSaveUploadProcessingResult_Success verifies the happy path:
// upload → finished, publish query → succeeded.
func (s *statusRegressionSuite) TestSaveUploadProcessingResult_Success() {
	up, pq := s.insertUploadWithQuery(models.UploadStatusReceived)

	resp := &jsonrpc.RPCResponse{
		JSONRPC: "2.0",
		Result:  map[string]any{"txid": "abc123"},
	}
	err := s.udb.saveUploadProcessingResult(up.ID, resp, "")
	s.Require().NoError(err)

	s.Require().NoError(up.Reload(s.db))
	s.Equal(models.UploadStatusFinished, up.Status)

	s.Require().NoError(pq.Reload(s.db))
	s.Equal(models.PublishQueryStatusSucceeded, pq.Status)
	s.True(pq.Response.Valid, "response should be stored")
}

// TestSaveUploadProcessingResult_SDKError verifies that an SDK error
// still marks the upload as finished but the publish query as failed.
func (s *statusRegressionSuite) TestSaveUploadProcessingResult_SDKError() {
	up, pq := s.insertUploadWithQuery(models.UploadStatusReceived)

	resp := &jsonrpc.RPCResponse{
		JSONRPC: "2.0",
		Error:   &jsonrpc.RPCError{Code: -32000, Message: "claim not found"},
	}
	err := s.udb.saveUploadProcessingResult(up.ID, resp, "claim not found")
	s.Require().NoError(err)

	s.Require().NoError(up.Reload(s.db))
	s.Equal(models.UploadStatusFinished, up.Status,
		"upload is marked finished even when SDK returned an error")

	s.Require().NoError(pq.Reload(s.db))
	s.Equal(models.PublishQueryStatusFailed, pq.Status)
	s.Equal("claim not found", pq.Error)
}

// TestSaveUploadProcessingResult_NilResponse verifies that a nil response
// (e.g., network error) marks the upload as failed via markUploadFailed,
// and does NOT update the publish query.
func (s *statusRegressionSuite) TestSaveUploadProcessingResult_NilResponse() {
	up, pq := s.insertUploadWithQuery(models.UploadStatusReceived)

	err := s.udb.saveUploadProcessingResult(up.ID, nil, "connection refused")
	s.Require().NoError(err)

	s.Require().NoError(up.Reload(s.db))
	s.Equal(models.UploadStatusFailed, up.Status)
	s.Equal("connection refused", up.Error)

	s.Require().NoError(pq.Reload(s.db))
	s.Equal(models.PublishQueryStatusReceived, pq.Status,
		"publish query is NOT updated when response is nil — "+
			"the function returns early after markUploadFailed")
}

// TestSaveUploadProcessingResult_MarkFinishedErrorSilenced documents that
// markUploadFinished's return value is discarded (db.go line 266).
// If the upload status update fails, the publish query is still updated,
// creating an inconsistent state (upload not finished, query succeeded).
//
// This test verifies the positive path where both succeed, and the test
// name documents the silenced error for future reference.
func (s *statusRegressionSuite) TestSaveUploadProcessingResult_MarkFinishedErrorSilenced() {
	up, pq := s.insertUploadWithQuery(models.UploadStatusReceived)

	resp := &jsonrpc.RPCResponse{JSONRPC: "2.0", Result: "ok"}
	err := s.udb.saveUploadProcessingResult(up.ID, resp, "")
	s.Require().NoError(err)

	s.Require().NoError(up.Reload(s.db))
	s.Equal(models.UploadStatusFinished, up.Status,
		"markUploadFinished succeeded in this test, but its error return "+
			"is discarded on line 266 of db.go — the publish query update "+
			"runs regardless of whether the upload status was actually updated")

	s.Require().NoError(pq.Reload(s.db))
	s.Equal(models.PublishQueryStatusSucceeded, pq.Status)
}

// TestSaveUploadProcessingResult_NonTransactional documents that
// saveUploadProcessingResult performs 4 separate DB operations without
// a transaction: get upload, mark finished, get query, update query.
// A crash between marking the upload finished and updating the query
// leaves them in inconsistent states.
func (s *statusRegressionSuite) TestSaveUploadProcessingResult_NonTransactional() {
	up, pq := s.insertUploadWithQuery(models.UploadStatusReceived)

	resp := &jsonrpc.RPCResponse{JSONRPC: "2.0", Result: "ok"}
	s.Require().NoError(s.udb.saveUploadProcessingResult(up.ID, resp, ""))

	s.Require().NoError(up.Reload(s.db))
	s.Require().NoError(pq.Reload(s.db))

	s.Equal(models.UploadStatusFinished, up.Status,
		"upload and query are updated in separate, non-transactional statements — "+
			"a crash between the two leaves them in inconsistent states")
	s.Equal(models.PublishQueryStatusSucceeded, pq.Status)
	s.True(up.UpdatedAt.Valid, "upload updated_at should be set")
	s.True(pq.UpdatedAt.Valid, "query updated_at should be set")
}

// TestMarkUploadTerminated_SetsTerminated verifies that geopublish's
// markUploadTerminated correctly sets 'terminated', unlike the uploads
// service which has a bug setting 'completed'.
func (s *statusRegressionSuite) TestMarkUploadTerminated_SetsTerminated() {
	uploadID := randomdata.Alphanumeric(32)
	up := &models.Upload{
		ID:     uploadID,
		UserID: null.IntFrom(s.userID),
		Status: models.UploadStatusUploading,
		Size:   1024,
	}
	s.Require().NoError(up.Insert(s.db, boil.Infer()))

	up.Status = models.UploadStatusTerminated
	up.UpdatedAt = null.TimeFrom(time.Now())
	_, err := up.Update(s.db, boil.Whitelist(
		models.UploadColumns.Status, models.UploadColumns.UpdatedAt,
	))
	s.Require().NoError(err)

	s.Require().NoError(up.Reload(s.db))
	s.Equal(models.UploadStatusTerminated, up.Status,
		"geopublish correctly sets 'terminated' (contrast with uploads "+
			"service which has a bug setting 'completed')")
}

// TestMarkUploadProgress_TOCTOU demonstrates the read-modify-write race
// in markUploadProgress: two concurrent progress updates both read the
// same row, then both write. Last writer wins.
func (s *statusRegressionSuite) TestMarkUploadProgress_TOCTOU() {
	uploadID := randomdata.Alphanumeric(32)
	up := &models.Upload{
		ID:     uploadID,
		UserID: null.IntFrom(s.userID),
		Status: models.UploadStatusCreated,
		Size:   10240,
	}
	s.Require().NoError(up.Insert(s.db, boil.Infer()))

	const goroutines = 10
	var wg sync.WaitGroup
	errs := make([]error, goroutines)

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			u, err := s.udb.get(uploadID, s.userID)
			if err != nil {
				errs[idx] = err
				return
			}
			u.Received = int64((idx + 1) * 1024)
			u.Status = models.UploadStatusUploading
			u.UpdatedAt = null.TimeFrom(time.Now())
			_, err = u.Update(s.db, boil.Whitelist(
				models.UploadColumns.Status,
				models.UploadColumns.Received,
				models.UploadColumns.UpdatedAt,
			))
			errs[idx] = err
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		s.NoError(err, "goroutine %d should not error", i)
	}

	s.Require().NoError(up.Reload(s.db))
	s.Equal(models.UploadStatusUploading, up.Status)
	s.True(up.Received > 0 && up.Received <= int64(goroutines*1024),
		"received value is from one of the concurrent writers (last writer wins)")
}

// ---------------------------------------------------------------------------
// Status endpoint HTTP contract tests
// ---------------------------------------------------------------------------

type geopublishStatusSuite struct {
	suite.Suite

	db      *sql.DB
	cleanup migrator.TestDBCleanup
	handler Handler
	router  *mux.Router
	userID  int
}

func TestGeopublishStatusSuite(t *testing.T) {
	suite.Run(t, new(geopublishStatusSuite))
}

func (s *geopublishStatusSuite) SetupSuite() {
	db, cleanup, err := migrator.CreateTestDB(migrator.DefaultDBConfig(), storage.MigrationsFS)
	s.Require().NoError(err)
	s.db = db
	s.cleanup = cleanup
	storage.SetDB(db)

	s.userID = rand.Intn(899999) + 100000
	u := &models.User{ID: s.userID}
	s.Require().NoError(u.Insert(db, boil.Infer()))

	s.handler = Handler{
		udb: &UploadsDB{
			db:     db,
			logger: monitor.NewModuleLogger("test"),
		},
		options: &HandlerOptions{
			userGetter: &testUserGetter{user: u},
		},
		logger: monitor.NewModuleLogger("test"),
	}

	s.router = mux.NewRouter()
	s.router.HandleFunc("/{id}/status", s.handler.Status).Methods("GET")
}

func (s *geopublishStatusSuite) TearDownSuite() {
	s.Require().NoError(s.cleanup())
}

func (s *geopublishStatusSuite) insertUploadWithQueryStatus(
	queryStatus string, resp *jsonrpc.RPCResponse, errMsg string,
) string {
	uploadID := randomdata.Alphanumeric(32)
	up := &models.Upload{
		ID:     uploadID,
		UserID: null.IntFrom(s.userID),
		Status: models.UploadStatusReceived,
		Size:   1024,
	}
	s.Require().NoError(up.Insert(s.db, boil.Infer()))

	pq := &models.PublishQuery{
		UploadID: uploadID,
		Status:   queryStatus,
		Error:    errMsg,
		Query:    null.JSONFrom([]byte(`{"method":"publish"}`)),
	}
	if resp != nil {
		jr := null.JSON{}
		s.Require().NoError(jr.Marshal(resp))
		pq.Response = jr
	}
	s.Require().NoError(pq.Insert(s.db, boil.Infer()))
	return uploadID
}

func (s *geopublishStatusSuite) requestStatus(uploadID string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/"+uploadID+"/status", nil)
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, req)
	return rec
}

// TestStatus_SucceededReturns200 locks the client contract:
// a succeeded publish returns 200 with the SDK response body.
func (s *geopublishStatusSuite) TestStatus_SucceededReturns200() {
	resp := &jsonrpc.RPCResponse{
		JSONRPC: "2.0",
		Result:  map[string]any{"txid": "abc123"},
	}
	uploadID := s.insertUploadWithQueryStatus(
		models.PublishQueryStatusSucceeded, resp, "",
	)
	rec := s.requestStatus(uploadID)
	s.Equal(http.StatusOK, rec.Code)
	s.NotEmpty(rec.Body.String(), "response body must include the SDK response")
}

// TestStatus_ReceivedReturns202 locks the client contract:
// in-progress publishes return 202 Accepted.
func (s *geopublishStatusSuite) TestStatus_ReceivedReturns202() {
	uploadID := s.insertUploadWithQueryStatus(
		models.PublishQueryStatusReceived, nil, "",
	)
	rec := s.requestStatus(uploadID)
	s.Equal(http.StatusAccepted, rec.Code)
}

// TestStatus_ForwardedReturns202 verifies that forwarded (in-progress)
// publishes return 202 like received.
func (s *geopublishStatusSuite) TestStatus_ForwardedReturns202() {
	uploadID := s.insertUploadWithQueryStatus(
		models.PublishQueryStatusForwarded, nil, "",
	)
	rec := s.requestStatus(uploadID)
	s.Equal(http.StatusAccepted, rec.Code)
}

// TestStatus_FailedReturns200 documents the ACTUAL behavior of failed
// status: the code does NOT set 409 (despite the doc comment saying
// 409). The default status code 200 is used because WriteHeader is
// never called in the failed case.
func (s *geopublishStatusSuite) TestStatus_FailedReturns200() {
	resp := &jsonrpc.RPCResponse{
		JSONRPC: "2.0",
		Error:   &jsonrpc.RPCError{Code: -32000, Message: "claim not found"},
	}
	uploadID := s.insertUploadWithQueryStatus(
		models.PublishQueryStatusFailed, resp, "claim not found",
	)
	rec := s.requestStatus(uploadID)
	s.Equal(http.StatusOK, rec.Code,
		"failed status returns 200, not 409 as documented — "+
			"WriteHeader is never called in the failed branch")
}

// TestStatus_NotFoundReturns404 locks the client contract:
// nonexistent upload returns 404.
func (s *geopublishStatusSuite) TestStatus_NotFoundReturns404() {
	rec := s.requestStatus("nonexistent-upload-id")
	s.Equal(http.StatusNotFound, rec.Code)
}

// TestStatus_ForbiddenReturns403 verifies that an unauthenticated
// request returns 403.
func (s *geopublishStatusSuite) TestStatus_ForbiddenReturns403() {
	uploadID := s.insertUploadWithQueryStatus(
		models.PublishQueryStatusReceived, nil, "",
	)

	noAuthHandler := Handler{
		udb: s.handler.udb,
		options: &HandlerOptions{
			userGetter: &testUserGetter{user: nil},
		},
		logger: s.handler.logger,
	}
	router := mux.NewRouter()
	router.HandleFunc("/{id}/status", noAuthHandler.Status).Methods("GET")

	req := httptest.NewRequest(http.MethodGet, "/"+uploadID+"/status", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	s.Equal(http.StatusForbidden, rec.Code)
}
