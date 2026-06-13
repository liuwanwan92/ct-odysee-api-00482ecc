package asynquery

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/OdyseeTeam/odysee-api/app/auth"
	"github.com/OdyseeTeam/odysee-api/app/query"
	"github.com/OdyseeTeam/odysee-api/app/wallet"
	"github.com/OdyseeTeam/odysee-api/internal/e2etest"
	"github.com/OdyseeTeam/odysee-api/internal/tasks"
	"github.com/OdyseeTeam/odysee-api/internal/testdeps"
	"github.com/OdyseeTeam/odysee-api/models"
	"github.com/OdyseeTeam/odysee-api/pkg/keybox"
	"github.com/OdyseeTeam/odysee-api/pkg/logging/zapadapter"

	"github.com/Pallinder/go-randomdata"
	"github.com/gorilla/mux"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/suite"
	"github.com/volatiletech/null"
	"github.com/volatiletech/sqlboiler/boil"
	"github.com/volatiletech/sqlboiler/queries/qm"
	"github.com/ybbus/jsonrpc/v2"
)

type regressionSuite struct {
	suite.Suite

	userHelper  *e2etest.UserTestHelper
	redisHelper *testdeps.RedisTestHelper
	keyfob      *keybox.Keyfob
	launcher    *Launcher
	router      *mux.Router
	server      *httptest.Server
}

func TestRegressionSuite(t *testing.T) {
	suite.Run(t, new(regressionSuite))
}

func (s *regressionSuite) SetupSuite() {
	s.userHelper = &e2etest.UserTestHelper{}
	s.Require().NoError(s.userHelper.Setup(s.T()))

	s.redisHelper = testdeps.NewRedisTestHelper(s.T())

	kf, err := keybox.GenerateKeyfob()
	s.Require().NoError(err)
	s.keyfob = kf

	s.launcher, s.router, s.server = s.buildStack(s.redisHelper)
	s.T().Cleanup(s.server.Close)
	s.T().Cleanup(s.launcher.Shutdown)
}

func (s *regressionSuite) buildStack(rh *testdeps.RedisTestHelper) (*Launcher, *mux.Router, *httptest.Server) {
	router := mux.NewRouter().PathPrefix("/api/v1").Subrouter()
	launcher := NewLauncher(
		WithRequestsConnOpts(rh.AsynqOpts),
		WithLogger(zapadapter.NewKV(nil)),
		WithPrivateKey(s.keyfob.PrivateKey()),
		WithDB(s.userHelper.DB),
		WithUploadServiceURL("https://uploads.odysee.com/v1/"),
	)
	router.Use(auth.Middleware(s.userHelper.Auther))
	err := launcher.InstallRoutes(router)
	s.Require().NoError(err)
	server := httptest.NewServer(router)
	return launcher, router, server
}

func (s *regressionSuite) makeStreamCreateRequest(uploadID string) []byte {
	req := jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
		"name":                 "regression-test",
		"title":                "Regression test publish",
		"bid":                  "0.01000000",
		"languages":            []string{"en"},
		"tags":                 []string{"c:disable-comments"},
		"blocking":             true,
		"license":              "None",
		"channel_id":           "febc557fcfbe5c1813eb621f7d38a80bc4355085",
		"allow_duplicate_name": true,
		FilePathParam:          "https://uploads-v4.odysee.com/v1/uploads/" + uploadID,
	})
	req.ID = 1
	b, err := json.Marshal(req)
	s.Require().NoError(err)
	return b
}

func (s *regressionSuite) insertQuery(id, uploadID, status string, response *jsonrpc.RPCResponse) *models.Asynquery {
	aq := models.Asynquery{
		ID:         id,
		UserID:     s.userHelper.UserID(),
		UploadID:   uploadID,
		Status:     status,
		ReadyToRun: true,
	}
	if response != nil {
		jr := null.JSON{}
		s.Require().NoError(jr.Marshal(response))
		aq.Response = jr
	}
	dummyReq, _ := json.Marshal(jsonrpc.NewRequest("stream_create", map[string]any{"name": "test"}))
	aq.Body = null.JSONFrom(dummyReq)
	s.Require().NoError(aq.Insert(s.userHelper.DB, boil.Infer()))
	return &aq
}

func (s *regressionSuite) mockRPCResponse() *jsonrpc.RPCResponse {
	return &jsonrpc.RPCResponse{
		JSONRPC: "2.0",
		Result: map[string]any{
			"txid": "abc123",
			"outputs": []any{
				map[string]any{"name": "regression-test", "claim_id": "def456"},
			},
		},
	}
}

// TestConcurrentDuplicateSubmission verifies that 10 concurrent HTTP POSTs
// with the same upload_id produce exactly 1 DB record and all return the
// same query_id — the core idempotency guarantee for frontend retries.
func (s *regressionSuite) TestConcurrentDuplicateSubmission() {
	uploadID := randomdata.Alphanumeric(64)
	body := s.makeStreamCreateRequest(uploadID)

	const n = 10
	var wg sync.WaitGroup
	results := make([]struct {
		code    int
		queryID string
		err     error
	}, n)

	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(idx int) {
			defer wg.Done()
			req, err := http.NewRequest(http.MethodPost, s.server.URL+"/api/v1/asynqueries/", bytes.NewReader(body))
			if err != nil {
				results[idx].err = err
				return
			}
			req.Header.Set(wallet.AuthorizationHeader, s.userHelper.TokenHeader)
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				results[idx].err = err
				return
			}
			defer resp.Body.Close()
			results[idx].code = resp.StatusCode

			respBody, _ := io.ReadAll(resp.Body)
			rr := &Response{}
			if err := json.Unmarshal(respBody, rr); err == nil {
				if p, ok := rr.Payload.(QueryCreatedPayload); ok {
					results[idx].queryID = p.QueryID
				}
			}
		}(i)
	}
	wg.Wait()

	queryIDs := map[string]bool{}
	for i, r := range results {
		s.Require().NoError(r.err, "request %d failed", i)
		s.Equal(http.StatusCreated, r.code, "request %d got wrong status", i)
		if r.queryID != "" {
			queryIDs[r.queryID] = true
		}
	}
	s.Len(queryIDs, 1, "all responses must return the same query_id")

	aqs, err := models.Asynqueries(
		models.AsynqueryWhere.UploadID.EQ(uploadID),
		models.AsynqueryWhere.UserID.EQ(s.userHelper.UserID()),
	).All(s.userHelper.DB)
	s.Require().NoError(err)
	s.Len(aqs, 1, "exactly 1 DB record must exist")
}

// TestConcurrentPolling verifies that 10 concurrent GETs to the same
// query return consistent results and no 500 errors.
func (s *regressionSuite) TestConcurrentPolling() {
	queryID := fmt.Sprintf("poll-test-%s", randomdata.Alphanumeric(32))
	uploadID := randomdata.Alphanumeric(64)
	s.insertQuery(queryID, uploadID, models.AsynqueryStatusReceived, nil)

	pollAndCollect := func(expectedCode int) []int {
		const n = 10
		codes := make([]int, n)
		var wg sync.WaitGroup
		wg.Add(n)
		for i := 0; i < n; i++ {
			go func(idx int) {
				defer wg.Done()
				req, _ := http.NewRequest(http.MethodGet, s.server.URL+"/api/v1/asynqueries/"+queryID, nil)
				req.Header.Set(wallet.AuthorizationHeader, s.userHelper.TokenHeader)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					return
				}
				defer resp.Body.Close()
				io.ReadAll(resp.Body)
				codes[idx] = resp.StatusCode
			}(i)
		}
		wg.Wait()
		return codes
	}

	codes := pollAndCollect(http.StatusNoContent)
	for i, code := range codes {
		s.Equal(http.StatusNoContent, code, "processing poll %d got wrong status", i)
	}

	aq, err := models.FindAsynquery(s.userHelper.DB, queryID)
	s.Require().NoError(err)
	mockResp := s.mockRPCResponse()
	jr := null.JSON{}
	s.Require().NoError(jr.Marshal(mockResp))
	aq.Status = models.AsynqueryStatusSucceeded
	aq.Response = jr
	aq.UpdatedAt = null.TimeFrom(time.Now())
	_, err = aq.Update(s.userHelper.DB, boil.Infer())
	s.Require().NoError(err)

	codes = pollAndCollect(http.StatusOK)
	for i, code := range codes {
		s.Equal(http.StatusOK, code, "succeeded poll %d got wrong status", i)
	}
}

// TestServiceRestartRecovery verifies that a brand-new CallManager (simulating
// a process restart) can still serve correct status for queries created by the
// previous instance.
func (s *regressionSuite) TestServiceRestartRecovery() {
	succeededID := fmt.Sprintf("restart-ok-%s", randomdata.Alphanumeric(32))
	pendingID := fmt.Sprintf("restart-pending-%s", randomdata.Alphanumeric(32))
	uploadID1 := randomdata.Alphanumeric(64)
	uploadID2 := randomdata.Alphanumeric(64)

	mockResp := s.mockRPCResponse()
	s.insertQuery(succeededID, uploadID1, models.AsynqueryStatusSucceeded, mockResp)
	s.insertQuery(pendingID, uploadID2, models.AsynqueryStatusReceived, nil)

	rh2 := testdeps.NewRedisTestHelper(s.T(), 1)
	launcher2, _, server2 := s.buildStack(rh2)
	defer server2.Close()
	defer launcher2.Shutdown()

	req, _ := http.NewRequest(http.MethodGet, server2.URL+"/api/v1/asynqueries/"+succeededID, nil)
	req.Header.Set(wallet.AuthorizationHeader, s.userHelper.TokenHeader)
	resp, err := http.DefaultClient.Do(req)
	s.Require().NoError(err)
	defer resp.Body.Close()
	s.Equal(http.StatusOK, resp.StatusCode)

	body, _ := io.ReadAll(resp.Body)
	var rpcResp jsonrpc.RPCResponse
	s.Require().NoError(json.Unmarshal(body, &rpcResp))
	s.Equal("abc123", rpcResp.Result.(map[string]any)["txid"])

	s.NotEmpty(resp.Header.Get("X-Asynquery-Status"), "diagnostic header must be present after restart")
	s.Equal("succeeded", resp.Header.Get("X-Asynquery-Status"))

	req2, _ := http.NewRequest(http.MethodGet, server2.URL+"/api/v1/asynqueries/"+pendingID, nil)
	req2.Header.Set(wallet.AuthorizationHeader, s.userHelper.TokenHeader)
	resp2, err := http.DefaultClient.Do(req2)
	s.Require().NoError(err)
	defer resp2.Body.Close()
	s.Equal(http.StatusNoContent, resp2.StatusCode)
	s.Equal("received", resp2.Header.Get("X-Asynquery-Status"))
}

// TestRetryAfterFailure verifies that re-submitting the same upload_id after
// a failed query creates a new DB record while the old one remains queryable.
func (s *regressionSuite) TestRetryAfterFailure() {
	uploadID := randomdata.Alphanumeric(64)
	failedID := fmt.Sprintf("fail-%s", randomdata.Alphanumeric(32))

	failedResp := &jsonrpc.RPCResponse{
		JSONRPC: "2.0",
		Error:   &jsonrpc.RPCError{Code: -32000, Message: "SDK error"},
	}
	s.insertQuery(failedID, uploadID, models.AsynqueryStatusFailed, failedResp)

	body := s.makeStreamCreateRequest(uploadID)
	req, _ := http.NewRequest(http.MethodPost, s.server.URL+"/api/v1/asynqueries/", bytes.NewReader(body))
	req.Header.Set(wallet.AuthorizationHeader, s.userHelper.TokenHeader)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	s.Require().NoError(err)
	defer resp.Body.Close()
	s.Equal(http.StatusCreated, resp.StatusCode)

	respBody, _ := io.ReadAll(resp.Body)
	rr := &Response{}
	s.Require().NoError(json.Unmarshal(respBody, rr))
	newQueryID := rr.Payload.(QueryCreatedPayload).QueryID
	s.NotEqual(failedID, newQueryID, "retry must create a new record")

	aqs, err := models.Asynqueries(
		models.AsynqueryWhere.UploadID.EQ(uploadID),
		models.AsynqueryWhere.UserID.EQ(s.userHelper.UserID()),
		qm.OrderBy(models.AsynqueryColumns.CreatedAt+" DESC"),
	).All(s.userHelper.DB)
	s.Require().NoError(err)
	s.Len(aqs, 2, "both old and new records must exist")

	getReq, _ := http.NewRequest(http.MethodGet, s.server.URL+"/api/v1/asynqueries/"+failedID, nil)
	getReq.Header.Set(wallet.AuthorizationHeader, s.userHelper.TokenHeader)
	getResp, err := http.DefaultClient.Do(getReq)
	s.Require().NoError(err)
	defer getResp.Body.Close()
	s.Equal(http.StatusOK, getResp.StatusCode, "old failed query must still be accessible")

	getReq2, _ := http.NewRequest(http.MethodGet, s.server.URL+"/api/v1/asynqueries/"+newQueryID, nil)
	getReq2.Header.Set(wallet.AuthorizationHeader, s.userHelper.TokenHeader)
	getResp2, err := http.DefaultClient.Do(getReq2)
	s.Require().NoError(err)
	defer getResp2.Body.Close()
	s.Equal(http.StatusNoContent, getResp2.StatusCode, "new query must be in processing state")
}

// TestMergeIdempotencyAfterSuccess verifies that a duplicate
// forklift:upload:done message for an already-succeeded query is a no-op.
func (s *regressionSuite) TestMergeIdempotencyAfterSuccess() {
	uploadID := randomdata.Alphanumeric(64)
	queryID := fmt.Sprintf("merge-ok-%s", randomdata.Alphanumeric(32))
	mockResp := s.mockRPCResponse()
	s.insertQuery(queryID, uploadID, models.AsynqueryStatusSucceeded, mockResp)

	payload := tasks.ForkliftUploadDonePayload{
		UploadID: uploadID,
		UserID:   int32(s.userHelper.UserID()),
		Meta: tasks.UploadMeta{
			Size:     1024,
			FileName: "test.bin",
			SDHash:   "abcdef",
			Hash:     "123456",
		},
	}
	pb, err := json.Marshal(payload)
	s.Require().NoError(err)
	task := asynq.NewTask(tasks.ForkliftUploadDone, pb)

	err = s.launcher.manager.HandleMerge(context.Background(), task)
	s.Require().NoError(err)

	aq, err := models.FindAsynquery(s.userHelper.DB, queryID)
	s.Require().NoError(err)
	s.Equal(models.AsynqueryStatusSucceeded, aq.Status, "status must remain succeeded")
}

// TestResponseFormatBackwardCompat verifies the exact JSON shapes returned
// by each endpoint so that old clients don't break when we add diagnostics.
func (s *regressionSuite) TestResponseFormatBackwardCompat() {
	s.Run("create returns 201 with query_created", func() {
		uploadID := randomdata.Alphanumeric(64)
		body := s.makeStreamCreateRequest(uploadID)
		req, _ := http.NewRequest(http.MethodPost, s.server.URL+"/api/v1/asynqueries/", bytes.NewReader(body))
		req.Header.Set(wallet.AuthorizationHeader, s.userHelper.TokenHeader)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		s.Require().NoError(err)
		defer resp.Body.Close()
		s.Equal(http.StatusCreated, resp.StatusCode)

		respBody, _ := io.ReadAll(resp.Body)
		var raw map[string]any
		s.Require().NoError(json.Unmarshal(respBody, &raw))
		s.Equal("query_created", raw["status"])
		payload, ok := raw["payload"].(map[string]any)
		s.Require().True(ok, "payload must be an object")
		s.NotEmpty(payload["query_id"], "payload must contain query_id")
		_, hasError := raw["error"]
		s.False(hasError, "successful response must not contain error field")
	})

	s.Run("get processing returns 204 empty body", func() {
		queryID := fmt.Sprintf("compat-proc-%s", randomdata.Alphanumeric(32))
		s.insertQuery(queryID, randomdata.Alphanumeric(64), models.AsynqueryStatusReceived, nil)

		req, _ := http.NewRequest(http.MethodGet, s.server.URL+"/api/v1/asynqueries/"+queryID, nil)
		req.Header.Set(wallet.AuthorizationHeader, s.userHelper.TokenHeader)
		resp, err := http.DefaultClient.Do(req)
		s.Require().NoError(err)
		defer resp.Body.Close()
		s.Equal(http.StatusNoContent, resp.StatusCode)

		body, _ := io.ReadAll(resp.Body)
		s.Empty(body, "204 response must have empty body")
	})

	s.Run("get succeeded returns 200 with raw JSON-RPC response", func() {
		queryID := fmt.Sprintf("compat-ok-%s", randomdata.Alphanumeric(32))
		mockResp := s.mockRPCResponse()
		s.insertQuery(queryID, randomdata.Alphanumeric(64), models.AsynqueryStatusSucceeded, mockResp)

		req, _ := http.NewRequest(http.MethodGet, s.server.URL+"/api/v1/asynqueries/"+queryID, nil)
		req.Header.Set(wallet.AuthorizationHeader, s.userHelper.TokenHeader)
		resp, err := http.DefaultClient.Do(req)
		s.Require().NoError(err)
		defer resp.Body.Close()
		s.Equal(http.StatusOK, resp.StatusCode)

		body, _ := io.ReadAll(resp.Body)
		var rpcResp jsonrpc.RPCResponse
		s.Require().NoError(json.Unmarshal(body, &rpcResp), "body must be a valid JSON-RPC response")
		s.NotNil(rpcResp.Result, "result must be present")
		s.Nil(rpcResp.Error, "error must not be present in success response")
	})

	s.Run("get failed with response returns 200 with JSON-RPC error", func() {
		queryID := fmt.Sprintf("compat-fail-resp-%s", randomdata.Alphanumeric(32))
		failedResp := &jsonrpc.RPCResponse{
			JSONRPC: "2.0",
			Error:   &jsonrpc.RPCError{Code: -32000, Message: "claim not found"},
		}
		s.insertQuery(queryID, randomdata.Alphanumeric(64), models.AsynqueryStatusFailed, failedResp)

		req, _ := http.NewRequest(http.MethodGet, s.server.URL+"/api/v1/asynqueries/"+queryID, nil)
		req.Header.Set(wallet.AuthorizationHeader, s.userHelper.TokenHeader)
		resp, err := http.DefaultClient.Do(req)
		s.Require().NoError(err)
		defer resp.Body.Close()
		s.Equal(http.StatusOK, resp.StatusCode)

		body, _ := io.ReadAll(resp.Body)
		var rpcResp jsonrpc.RPCResponse
		s.Require().NoError(json.Unmarshal(body, &rpcResp), "body must be a valid JSON-RPC response")
		s.NotNil(rpcResp.Error, "error must be present")
		s.Equal("claim not found", rpcResp.Error.Message)
	})

	s.Run("get nonexistent returns 404", func() {
		req, _ := http.NewRequest(http.MethodGet, s.server.URL+"/api/v1/asynqueries/nonexistent-id", nil)
		req.Header.Set(wallet.AuthorizationHeader, s.userHelper.TokenHeader)
		resp, err := http.DefaultClient.Do(req)
		s.Require().NoError(err)
		defer resp.Body.Close()
		s.Equal(http.StatusNotFound, resp.StatusCode)
	})

	s.Run("get without auth returns 401", func() {
		queryID := fmt.Sprintf("compat-noauth-%s", randomdata.Alphanumeric(32))
		s.insertQuery(queryID, randomdata.Alphanumeric(64), models.AsynqueryStatusReceived, nil)

		req, _ := http.NewRequest(http.MethodGet, s.server.URL+"/api/v1/asynqueries/"+queryID, nil)
		resp, err := http.DefaultClient.Do(req)
		s.Require().NoError(err)
		defer resp.Body.Close()
		s.Equal(http.StatusUnauthorized, resp.StatusCode)
	})

	s.Run("diagnostic headers present but do not break response", func() {
		queryID := fmt.Sprintf("compat-headers-%s", randomdata.Alphanumeric(32))
		s.insertQuery(queryID, randomdata.Alphanumeric(64), models.AsynqueryStatusReceived, nil)

		req, _ := http.NewRequest(http.MethodGet, s.server.URL+"/api/v1/asynqueries/"+queryID, nil)
		req.Header.Set(wallet.AuthorizationHeader, s.userHelper.TokenHeader)
		resp, err := http.DefaultClient.Do(req)
		s.Require().NoError(err)
		defer resp.Body.Close()

		s.NotEmpty(resp.Header.Get("X-Asynquery-Status"))
		s.NotEmpty(resp.Header.Get("X-Asynquery-Created"))
		s.NotEmpty(resp.Header.Get("X-Asynquery-Upload-Id"))
		s.Equal(http.StatusNoContent, resp.StatusCode, "headers must not change the status code")
	})
}
