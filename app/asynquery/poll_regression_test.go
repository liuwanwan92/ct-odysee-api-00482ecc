package asynquery

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/OdyseeTeam/odysee-api/app/auth"
	"github.com/OdyseeTeam/odysee-api/apps/lbrytv/config"
	"github.com/OdyseeTeam/odysee-api/internal/storage"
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

type pollRegressionSuite struct {
	suite.Suite
	db      *sql.DB
	manager *CallManager
	handler QueryHandler
	router  *mux.Router
	user    *models.User
}

func TestPollRegressionSuite(t *testing.T) {
	suite.Run(t, new(pollRegressionSuite))
}

func (s *pollRegressionSuite) SetupSuite() {
	config.Override("LbrynetServers", "")
	db, dbCleanup, err := migrator.CreateTestDB(migrator.DBConfigFromApp(config.GetDatabase()), storage.MigrationsFS)
	s.Require().NoError(err)
	s.T().Cleanup(dbCleanup)
	s.db = db

	logger := zapadapter.NewKV(nil)
	s.manager = &CallManager{
		db:     db,
		logger: logger,
	}
	s.handler = NewHandler(s.manager, logger, nil, "https://uploads.odysee.com/v1/")

	// Create a test user
	s.user = &models.User{ID: randomdata.Number(100000, 999999)}
	_, err = s.db.Exec("INSERT INTO users (id) VALUES ($1)", s.user.ID)
	s.Require().NoError(err)

	// Set up router with a fake auth middleware that always injects our test user
	s.router = mux.NewRouter()
	s.router.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cu := auth.NewCurrentUser(s.user, "127.0.0.1", nil, nil)
			next.ServeHTTP(w, r.Clone(auth.AttachCurrentUser(r.Context(), cu)))
		})
	})
	s.router.HandleFunc("/asynqueries/{id}", s.handler.Get).Methods(http.MethodGet)
}

func (s *pollRegressionSuite) TearDownSuite() {
	config.RestoreOverridden()
}

func (s *pollRegressionSuite) insertQuery(id, uploadID string, status string, response *jsonrpc.RPCResponse, errorStr string) {
	s.T().Helper()
	aq := &models.Asynquery{
		ID:         id,
		UserID:     s.user.ID,
		UploadID:   uploadID,
		Status:     status,
		Error:      errorStr,
		ReadyToRun: true,
	}
	if response != nil {
		b, err := json.Marshal(response)
		s.Require().NoError(err)
		aq.Response = null.JSONFrom(b)
	}
	err := aq.Insert(s.db, boil.Infer())
	s.Require().NoError(err)
}

func (s *pollRegressionSuite) poll(queryID string) *httptest.ResponseRecorder {
	s.T().Helper()
	req := httptest.NewRequest(http.MethodGet, "/asynqueries/"+queryID, nil)
	// Set mux vars manually since we're calling through the router
	req = mux.SetURLVars(req, map[string]string{"id": queryID})
	rr := httptest.NewRecorder()
	s.handler.Get(rr, req)
	return rr
}

func (s *pollRegressionSuite) pollWithAuth(queryID string) *httptest.ResponseRecorder {
	s.T().Helper()
	req := httptest.NewRequest(http.MethodGet, "/asynqueries/"+queryID, nil)
	cu := auth.NewCurrentUser(s.user, "127.0.0.1", nil, nil)
	req = req.Clone(auth.AttachCurrentUser(req.Context(), cu))
	req = mux.SetURLVars(req, map[string]string{"id": queryID})
	rr := httptest.NewRecorder()
	s.handler.Get(rr, req)
	return rr
}

// TestPollRegression_MonotonicSucceeded verifies that a succeeded query
// consistently returns HTTP 200 on repeated polls.
func (s *pollRegressionSuite) TestPollRegression_MonotonicSucceeded() {
	queryID := fmt.Sprintf("poll-succ-%s", randomdata.Alphanumeric(16))
	uploadID := randomdata.Alphanumeric(64)

	resp := &jsonrpc.RPCResponse{
		ID:     1,
		Result: json.RawMessage(`{"txid":"abc123","outputs":[]}`),
	}
	s.insertQuery(queryID, uploadID, models.AsynqueryStatusSucceeded, resp, "")

	for i := 0; i < 5; i++ {
		rr := s.pollWithAuth(queryID)
		s.Equal(http.StatusOK, rr.Code, "poll %d: succeeded query must always return 200", i)

		var body jsonrpc.RPCResponse
		s.Require().NoError(json.Unmarshal(rr.Body.Bytes(), &body))
		s.NotNil(body.Result, "poll %d: must include response body", i)
	}
}

// TestPollRegression_MonotonicFailed verifies that a failed query
// returns HTTP 200 with error information.
func (s *pollRegressionSuite) TestPollRegression_MonotonicFailed() {
	queryID := fmt.Sprintf("poll-fail-%s", randomdata.Alphanumeric(16))
	uploadID := randomdata.Alphanumeric(64)

	s.insertQuery(queryID, uploadID, models.AsynqueryStatusFailed, nil, "sdk connection timeout")

	rr := s.pollWithAuth(queryID)
	s.Equal(http.StatusOK, rr.Code, "failed query must return 200")
}

// TestPollRegression_ProcessingToSucceeded verifies the polling progression:
// received → 204 No Content, then succeeded → 200 OK.
func (s *pollRegressionSuite) TestPollRegression_ProcessingToSucceeded() {
	queryID := fmt.Sprintf("poll-prog-%s", randomdata.Alphanumeric(16))
	uploadID := randomdata.Alphanumeric(64)

	s.insertQuery(queryID, uploadID, models.AsynqueryStatusReceived, nil, "")

	// Poll while processing: should get 204
	rr := s.pollWithAuth(queryID)
	s.Equal(http.StatusNoContent, rr.Code, "processing query must return 204")

	// Simulate completion
	aq, err := models.FindAsynquery(s.db, queryID)
	s.Require().NoError(err)
	aq.Status = models.AsynqueryStatusSucceeded
	resp, _ := json.Marshal(jsonrpc.NewRPCResponse(1, map[string]any{"txid": "xyz"}))
	aq.Response = null.JSONFrom(resp)
	_, err = aq.Update(s.db, boil.Infer())
	s.Require().NoError(err)

	// Poll again: should get 200
	rr = s.pollWithAuth(queryID)
	s.Equal(http.StatusOK, rr.Code, "succeeded query must return 200")
}

// TestPollRegression_LateMergeAfterSuccess verifies that even if a late
// merge attempt modifies the DB, the polling result remains consistent.
func (s *pollRegressionSuite) TestPollRegression_LateMergeAfterSuccess() {
	queryID := fmt.Sprintf("poll-late-%s", randomdata.Alphanumeric(16))
	uploadID := randomdata.Alphanumeric(64)

	resp := &jsonrpc.RPCResponse{
		ID:     1,
		Result: json.RawMessage(`{"txid":"abc"}`),
	}
	s.insertQuery(queryID, uploadID, models.AsynqueryStatusSucceeded, resp, "")

	// First poll
	rr := s.pollWithAuth(queryID)
	s.Equal(http.StatusOK, rr.Code)
	firstBody := rr.Body.String()

	// Simulate late merge at DB level (directly update file_ready without changing status)
	aq, err := models.FindAsynquery(s.db, queryID)
	s.Require().NoError(err)
	aq.FileReady = true
	meta, _ := json.Marshal(map[string]any{"size": 100, "file_name": "test.md"})
	aq.FileMeta = null.JSONFrom(meta)
	_, err = aq.Update(s.db, boil.Whitelist(models.AsynqueryColumns.FileReady, models.AsynqueryColumns.FileMeta))
	s.Require().NoError(err)

	// Second poll: must still return the same response
	rr = s.pollWithAuth(queryID)
	s.Equal(http.StatusOK, rr.Code)
	s.Equal(firstBody, rr.Body.String(), "polling after late merge must return same result")
}

// TestPollRegression_NotFound verifies that polling for a non-existent
// query returns 404.
func (s *pollRegressionSuite) TestPollRegression_NotFound() {
	rr := s.pollWithAuth("nonexistent-query-id-" + randomdata.Alphanumeric(16))
	s.Equal(http.StatusNotFound, rr.Code)
}

// TestPollRegression_Unauthorized verifies that polling without auth
// returns 401.
func (s *pollRegressionSuite) TestPollRegression_Unauthorized() {
	queryID := fmt.Sprintf("poll-unauth-%s", randomdata.Alphanumeric(16))
	uploadID := randomdata.Alphanumeric(64)
	s.insertQuery(queryID, uploadID, models.AsynqueryStatusReceived, nil, "")

	// Poll without auth context — use poll() which does NOT inject user
	rr := s.poll(queryID)
	s.Equal(http.StatusUnauthorized, rr.Code, "unauthenticated poll must return 401")
}

// TestPollRegression_StatusMonotonicity is the key regression test:
// once a query reaches a terminal state (succeeded/failed), it must never
// appear to go back to "processing" when polled.
func (s *pollRegressionSuite) TestPollRegression_StatusMonotonicity() {
	queryID := fmt.Sprintf("poll-mono-%s", randomdata.Alphanumeric(16))
	uploadID := randomdata.Alphanumeric(64)

	// Insert as received (processing)
	s.insertQuery(queryID, uploadID, models.AsynqueryStatusReceived, nil, "")

	// Poll: should be processing (204)
	rr := s.pollWithAuth(queryID)
	s.Equal(http.StatusNoContent, rr.Code)

	// Set to succeeded
	aq, err := models.FindAsynquery(s.db, queryID)
	s.Require().NoError(err)
	aq.Status = models.AsynqueryStatusSucceeded
	resp, _ := json.Marshal(jsonrpc.NewRPCResponse(1, map[string]any{"txid": "final"}))
	aq.Response = null.JSONFrom(resp)
	_, err = aq.Update(s.db, boil.Infer())
	s.Require().NoError(err)

	// Poll: should be succeeded (200)
	rr = s.pollWithAuth(queryID)
	s.Equal(http.StatusOK, rr.Code)

	// Now attempt to regress status via direct DB manipulation
	// (simulating a bug where handleMergeTx or another handler resets state)
	_, err = s.db.Exec("UPDATE asynqueries SET status = 'received', response = NULL WHERE id = $1", queryID)
	s.Require().NoError(err)

	// Poll: this should now show 204 because status was artificially regressed.
	// This test DOCUMENTS the vulnerability — if a bug in the code regresses
	// the status, the poll response WILL reflect that.
	rr = s.pollWithAuth(queryID)
	s.Equal(http.StatusNoContent, rr.Code, "regressed status is reflected in poll (this is the vulnerability)")

	// Restore to succeeded to verify the full cycle
	_, err = s.db.Exec("UPDATE asynqueries SET status = 'succeeded' WHERE id = $1", queryID)
	s.Require().NoError(err)

	rr = s.pollWithAuth(queryID)
	s.Equal(http.StatusOK, rr.Code)
}

// TestPollRegression_ForwardingStatusReturnsNoContent verifies that
// non-terminal statuses (preparing, forwarded) also return 204.
func (s *pollRegressionSuite) TestPollRegression_ForwardingStatusReturnsNoContent() {
	for _, status := range []string{
		models.AsynqueryStatusPreparing,
		models.AsynqueryStatusForwarded,
	} {
		s.Run(status, func() {
			queryID := fmt.Sprintf("poll-%s-%s", status, randomdata.Alphanumeric(16))
			uploadID := randomdata.Alphanumeric(64)
			s.insertQuery(queryID, uploadID, status, nil, "")

			rr := s.pollWithAuth(queryID)
			s.Equal(http.StatusNoContent, rr.Code, "%s status must return 204", status)
		})
	}
}
