package asynquery

import (
	"context"
	"database/sql"
	"encoding/json"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/OdyseeTeam/odysee-api/app/query"
	"github.com/OdyseeTeam/odysee-api/apps/lbrytv/config"
	"github.com/OdyseeTeam/odysee-api/internal/e2etest"
	"github.com/OdyseeTeam/odysee-api/internal/tasks"
	"github.com/OdyseeTeam/odysee-api/models"
	"github.com/OdyseeTeam/odysee-api/pkg/logging/zapadapter"

	"github.com/Pallinder/go-randomdata"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/suite"
	"github.com/volatiletech/null"
	"github.com/volatiletech/sqlboiler/boil"
	"github.com/ybbus/jsonrpc/v2"
)

type asynquerySuite struct {
	suite.Suite

	manager    *CallManager
	userHelper *e2etest.UserTestHelper
}

func TestParseFilePath(t *testing.T) {
	shortID := randomdata.Alphanumeric(32)
	longID := randomdata.Alphanumeric(64)
	tests := []struct {
		filePath string
		want     *FileLocation
		wantErr  bool
	}{
		{
			filePath: "https://uploads.odysee.com/v1/uploads/" + shortID,
			want:     &FileLocation{Server: "uploads.odysee.com", UploadID: shortID},
			wantErr:  false,
		},
		{
			filePath: "https://uploads.odysee.com/v1/uploads/" + longID,
			want:     &FileLocation{Server: "uploads.odysee.com", UploadID: longID},
			wantErr:  false,
		},
		{
			filePath: "invalidpath",
			want:     nil,
			wantErr:  true,
		},
		{
			filePath: "https://uploads.odysee.com/v1/uploads/123",
			want:     nil,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.filePath, func(t *testing.T) {
			got, err := parseFilePath(tt.filePath)
			if (err != nil) != tt.wantErr {
				t.Errorf("parseFilePath() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("parseFilePath() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestAsynquerySuite(t *testing.T) {
	suite.Run(t, new(asynquerySuite))
}

func (s *asynquerySuite) TestCall() {
	uploadID := randomdata.Alphanumeric(64)
	req := jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
		"name":          "publish2test-dummymd",
		"title":         "Publish v2 test for dummy.md",
		"description":   "",
		"locations":     []string{},
		"bid":           "0.01000000",
		"languages":     []string{"en"},
		"tags":          []string{"c:disable-comments"},
		"thumbnail_url": "https://thumbs.odycdn.com/92399dc6df41af6f7c61def97335dfa5.webp",
		"release_time":  1661882701,
		"blocking":      true,
		"preview":       false,
		"license":       "None",
		"channel_id":    "febc557fcfbe5c1813eb621f7d38a80bc4355085",
		FilePathParam:   "https://uploads-v4.api.na-backend.odysee.com/v1/uploads/" + uploadID,
	})
	req.ID = randomdata.Number(1, 999999999)

	// Making sure there are no duplicate entries afterwards
	for i := 0; i < 10; i++ {
		_, err := s.manager.Call(s.userHelper.UserID(), req)
		s.Require().NoError(err)
	}
	aqs, err := models.Asynqueries(
		models.AsynqueryWhere.UploadID.EQ(uploadID),
		models.AsynqueryWhere.UserID.EQ(s.userHelper.UserID()),
	).All(s.userHelper.DB)
	s.Require().NoError(err)
	s.EqualValues(1, len(aqs))

	aq := aqs[0]
	s.EqualValues(uploadID, aq.UploadID)
	s.EqualValues(s.userHelper.UserID(), aq.UserID)
	s.EqualValues(models.AsynqueryStatusReceived, aq.Status)

	dreq := &jsonrpc.RPCRequest{}
	s.Require().NoError(aq.Body.Unmarshal(dreq))
	dparams := dreq.Params.(map[string]any)
	params := req.Params.(map[string]any)
	s.Equal(params["name"], dparams["name"])
	s.Equal(params["title"], dparams["title"])
	s.Equal(params[FilePathParam], dparams[FilePathParam])
}

func (s *asynquerySuite) SetupSuite() {
	s.userHelper = &e2etest.UserTestHelper{}
	s.Require().NoError(s.userHelper.Setup(s.T()))

	ro, err := config.GetRedisBusOpts()
	s.Require().NoError(err)
	m, err := NewCallManager(ro, s.userHelper.DB, zapadapter.NewKV(nil))
	s.Require().NoError(err)
	s.manager = m
	// This should be called per-test, if needed
	// go m.Start()
}

func (s *asynquerySuite) TearDownSuite() {
	config.RestoreOverridden()
	s.manager.Shutdown()
}

// TestConcurrentDuplicateCall verifies that concurrent calls with the same
// uploadID produce exactly one DB row (regression for duplicate content creation).
func (s *asynquerySuite) TestConcurrentDuplicateCall() {
	uploadID := randomdata.Alphanumeric(64)
	req := jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
		"name":        "concurrent-test",
		"bid":         "0.01",
		FilePathParam: "https://uploads-v4.api.na-backend.odysee.com/v1/uploads/" + uploadID,
	})
	req.ID = randomdata.Number(1, 999999999)

	const N = 20
	var wg sync.WaitGroup
	results := make([]*models.Asynquery, N)
	errs := make([]error, N)

	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			aq, err := s.manager.Call(s.userHelper.UserID(), req)
			results[idx] = aq
			errs[idx] = err
		}(i)
	}
	wg.Wait()

	successCount := 0
	for _, err := range errs {
		if err == nil {
			successCount++
		}
	}
	s.Equal(N, successCount, "all concurrent calls should succeed")

	aqs, err := models.Asynqueries(
		models.AsynqueryWhere.UploadID.EQ(uploadID),
		models.AsynqueryWhere.UserID.EQ(s.userHelper.UserID()),
	).All(s.userHelper.DB)
	s.Require().NoError(err)
	s.EqualValues(1, len(aqs), "exactly one asynquery row should exist after concurrent calls")
	s.EqualValues(models.AsynqueryStatusReceived, aqs[0].Status)
}

// TestConcurrentPolling verifies that multiple goroutines can read the same
// query record concurrently without inconsistency.
func (s *asynquerySuite) TestConcurrentPolling() {
	uploadID := randomdata.Alphanumeric(64)
	req := jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
		"name":        "poll-test",
		"bid":         "0.01",
		FilePathParam: "https://uploads-v4.api.na-backend.odysee.com/v1/uploads/" + uploadID,
	})
	req.ID = randomdata.Number(1, 999999999)

	aq, err := s.manager.Call(s.userHelper.UserID(), req)
	s.Require().NoError(err)
	s.Require().NotNil(aq)

	const N = 10
	var wg sync.WaitGroup
	polledRecords := make([]*models.Asynquery, N)
	pollErrs := make([]error, N)

	ctx := context.Background()
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			record, pErr := s.manager.getQueryRecord(ctx, queryParams{
				queryID: aq.ID,
				userID:  s.userHelper.UserID(),
			})
			polledRecords[idx] = record
			pollErrs[idx] = pErr
		}(i)
	}
	wg.Wait()

	for i := 0; i < N; i++ {
		s.NoError(pollErrs[i], "poll %d should not error", i)
		s.NotNil(polledRecords[i], "poll %d should return a record", i)
		s.Equal(aq.ID, polledRecords[i].ID, "all polls should return the same record")
		s.Equal(models.AsynqueryStatusReceived, polledRecords[i].Status)
	}
}

// TestQueryAfterServiceRestart simulates a service restart by creating a new
// CallManager and verifying it can query records in various states.
func (s *asynquerySuite) TestQueryAfterServiceRestart() {
	// Create records in different states.
	receivedID := randomdata.Alphanumeric(64)
	succeededID := randomdata.Alphanumeric(64)
	failedID := randomdata.Alphanumeric(64)

	for _, tc := range []struct {
		uploadID string
		status   string
	}{
		{receivedID, models.AsynqueryStatusReceived},
		{succeededID, models.AsynqueryStatusSucceeded},
		{failedID, models.AsynqueryStatusFailed},
	} {
		rb, _ := json.Marshal(jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
			"name":        "restart-test-" + tc.status,
			"bid":         "0.01",
			FilePathParam: "https://uploads-v4.api.na-backend.odysee.com/v1/uploads/" + tc.uploadID,
		}))
		aq := &models.Asynquery{
			ID:         randomdata.Alphanumeric(32),
			UserID:     s.userHelper.UserID(),
			UploadID:   tc.uploadID,
			Status:     tc.status,
			ReadyToRun: true,
			Body:       null.JSONFrom(rb),
		}
		err := aq.Insert(s.userHelper.DB, boil.Infer())
		s.Require().NoError(err)
	}

	// Create a new CallManager (simulates restart).
	ro, err := config.GetRedisBusOpts()
	s.Require().NoError(err)
	newManager, err := NewCallManager(ro, s.userHelper.DB, zapadapter.NewKV(nil))
	s.Require().NoError(err)
	defer newManager.Shutdown()

	ctx := context.Background()

	// Verify: can query received record.
	received, err := newManager.getQueryRecord(ctx, queryParams{uploadID: receivedID, userID: s.userHelper.UserID()})
	s.Require().NoError(err)
	s.Equal(models.AsynqueryStatusReceived, received.Status)

	// Verify: can query succeeded record.
	succeeded, err := newManager.getQueryRecord(ctx, queryParams{uploadID: succeededID, userID: s.userHelper.UserID()})
	s.Require().NoError(err)
	s.Equal(models.AsynqueryStatusSucceeded, succeeded.Status)

	// Verify: can query failed record.
	failed, err := newManager.getQueryRecord(ctx, queryParams{uploadID: failedID, userID: s.userHelper.UserID()})
	s.Require().NoError(err)
	s.Equal(models.AsynqueryStatusFailed, failed.Status)

	// Verify: calling with a received uploadID is idempotent (no new row).
	receivedReq := jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
		"name":        "restart-test-received",
		"bid":         "0.01",
		FilePathParam: "https://uploads-v4.api.na-backend.odysee.com/v1/uploads/" + receivedID,
	})
	receivedReq.ID = 1
	aq, err := newManager.Call(s.userHelper.UserID(), receivedReq)
	s.Require().NoError(err)
	s.NotNil(aq)

	allReceived, err := models.Asynqueries(
		models.AsynqueryWhere.UploadID.EQ(receivedID),
		models.AsynqueryWhere.UserID.EQ(s.userHelper.UserID()),
	).All(s.userHelper.DB)
	s.Require().NoError(err)
	s.EqualValues(1, len(allReceived), "should still be exactly 1 row for received uploadID")

	// Verify: calling with a failed uploadID creates a new record.
	failedReq := jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
		"name":        "restart-test-failed",
		"bid":         "0.01",
		FilePathParam: "https://uploads-v4.api.na-backend.odysee.com/v1/uploads/" + failedID,
	})
	failedReq.ID = 2
	aq, err = newManager.Call(s.userHelper.UserID(), failedReq)
	s.Require().NoError(err)
	s.NotNil(aq)

	allFailed, err := models.Asynqueries(
		models.AsynqueryWhere.UploadID.EQ(failedID),
		models.AsynqueryWhere.UserID.EQ(s.userHelper.UserID()),
	).All(s.userHelper.DB)
	s.Require().NoError(err)
	s.EqualValues(2, len(allFailed), "should have 2 rows for failed uploadID (old + new)")
}

// TestHandleMergeTx verifies the state transitions in handleMergeTx.
func (s *asynquerySuite) TestHandleMergeTx() {
	tests := []struct {
		name           string
		setupState     string // "draft", "committed", "succeeded", "failed"
		fileReady      bool
		wantFireSDK    bool
		wantErr        bool
		wantFileReady  bool
	}{
		{
			name:          "draft query, file arrives first",
			setupState:    "draft",
			fileReady:     false,
			wantFireSDK:   false,
			wantFileReady: true,
		},
		{
			name:        "committed query, file arrives",
			setupState:  "committed",
			fileReady:   false,
			wantFireSDK: true,
		},
		{
			name:        "already succeeded, drop event",
			setupState:  "succeeded",
			fileReady:   false,
			wantFireSDK: false,
		},
		{
			name:        "previously failed, no action",
			setupState:  "failed",
			fileReady:   false,
			wantFireSDK: false,
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			uploadID := randomdata.Alphanumeric(64)
			rb, _ := json.Marshal(jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
				"name": "merge-test",
				"bid":  "0.01",
			}))

			aq := &models.Asynquery{
				ID:         randomdata.Alphanumeric(32),
				UserID:     s.userHelper.UserID(),
				UploadID:   uploadID,
				Body:       null.JSONFrom(rb),
				ReadyToRun: tt.setupState != "draft",
				FileReady:  tt.fileReady,
			}
			switch tt.setupState {
			case "succeeded":
				aq.Status = models.AsynqueryStatusSucceeded
			case "failed":
				aq.Status = models.AsynqueryStatusFailed
			default:
				aq.Status = models.AsynqueryStatusReceived
			}

			err := aq.Insert(s.userHelper.DB, boil.Infer())
			s.Require().NoError(err)

			payload := tasks.ForkliftUploadDonePayload{
				UploadID: uploadID,
				UserID:   int32(s.userHelper.UserID()),
				Meta: tasks.UploadMeta{
					Size:     1024,
					FileName: "test.mp4",
					SDHash:   "abc123",
					Hash:     "def456",
				},
			}
			log := zapadapter.NewKV(nil)

			resultAq, shouldFireSDK, err := s.manager.handleMergeTx(payload, log)

			if tt.wantErr {
				s.Error(err)
				return
			}
			s.Require().NoError(err)
			s.Equal(tt.wantFireSDK, shouldFireSDK, "shouldFireSDK mismatch")

			if tt.wantFileReady {
				s.Require().NotNil(resultAq)
				// Re-fetch to verify DB state.
				dbAq, err := models.Asynqueries(
					models.AsynqueryWhere.ID.EQ(resultAq.ID),
				).One(s.userHelper.DB)
				s.Require().NoError(err)
				s.True(dbAq.FileReady, "file_ready should be true in DB")
				s.True(dbAq.FileMeta.Valid, "file_meta should be set in DB")
			}
		})
	}
}

// TestGetQueryRecordNotFound verifies that a non-existent query returns an error.
func (s *asynquerySuite) TestGetQueryRecordNotFound() {
	ctx := context.Background()
	_, err := s.manager.getQueryRecord(ctx, queryParams{
		queryID: "nonexistent-id-" + randomdata.Alphanumeric(16),
		userID:  s.userHelper.UserID(),
	})
	s.Error(err, "should error for non-existent query")
}

// TestCallIdempotentAfterDelay verifies that calling again after a delay
// still produces exactly one row (catches timing-related races).
func (s *asynquerySuite) TestCallIdempotentAfterDelay() {
	uploadID := randomdata.Alphanumeric(64)
	req := jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
		"name":        "delay-test",
		"bid":         "0.01",
		FilePathParam: "https://uploads-v4.api.na-backend.odysee.com/v1/uploads/" + uploadID,
	})
	req.ID = randomdata.Number(1, 999999999)

	// First call.
	aq1, err := s.manager.Call(s.userHelper.UserID(), req)
	s.Require().NoError(err)
	s.Require().NotNil(aq1)

	// Wait briefly to ensure different timestamps.
	time.Sleep(10 * time.Millisecond)

	// Second call.
	aq2, err := s.manager.Call(s.userHelper.UserID(), req)
	s.Require().NoError(err)
	s.Require().NotNil(aq2)

	// Should be same record.
	s.Equal(aq1.ID, aq2.ID, "both calls should return the same record")

	aqs, err := models.Asynqueries(
		models.AsynqueryWhere.UploadID.EQ(uploadID),
		models.AsynqueryWhere.UserID.EQ(s.userHelper.UserID()),
	).All(s.userHelper.DB)
	s.Require().NoError(err)
	s.EqualValues(1, len(aqs))
}

// TestRobustCallNonExistentUser verifies that robustCall returns SkipRetry
// when the user does not have an SDK address configured.
func (s *asynquerySuite) TestRobustCallNonExistentUser() {
	rb, _ := json.Marshal(jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
		"name": "error-test",
		"bid":  "0.01",
	}))
	aq := &models.Asynquery{
		ID:         randomdata.Alphanumeric(32),
		UserID:     999999, // Non-existent user
		UploadID:   randomdata.Alphanumeric(64),
		Status:     models.AsynqueryStatusReceived,
		ReadyToRun: true,
		Body:       null.JSONFrom(rb),
	}
	err := aq.Insert(s.userHelper.DB, boil.Infer())
	s.Require().NoError(err)

	ctx := context.Background()
	result := s.manager.robustCall(ctx, aq, nil)
	s.Equal(asynq.SkipRetry, result, "should skip retry for non-existent user")
}

// TestRobustCallInvalidBody verifies that robustCall returns SkipRetry
// when the stored request body cannot be unmarshaled.
func (s *asynquerySuite) TestRobustCallInvalidBody() {
	aq := &models.Asynquery{
		ID:         randomdata.Alphanumeric(32),
		UserID:     s.userHelper.UserID(),
		UploadID:   randomdata.Alphanumeric(64),
		Status:     models.AsynqueryStatusReceived,
		ReadyToRun: true,
		Body:       null.JSONFrom([]byte(`{invalid json`)),
	}
	err := aq.Insert(s.userHelper.DB, boil.Infer())
	s.Require().NoError(err)

	ctx := context.Background()
	result := s.manager.robustCall(ctx, aq, nil)
	s.Equal(asynq.SkipRetry, result, "should skip retry for invalid body")
}

// TestRobustCallInvalidParams verifies that robustCall returns SkipRetry
// when the request params cannot be extracted as a map.
func (s *asynquerySuite) TestRobustCallInvalidParams() {
	// Create a request with non-map params (a string).
	rb, _ := json.Marshal(jsonrpc.NewRequest(query.MethodStreamCreate, "not-a-map"))
	aq := &models.Asynquery{
		ID:         randomdata.Alphanumeric(32),
		UserID:     s.userHelper.UserID(),
		UploadID:   randomdata.Alphanumeric(64),
		Status:     models.AsynqueryStatusReceived,
		ReadyToRun: true,
		Body:       null.JSONFrom(rb),
	}
	err := aq.Insert(s.userHelper.DB, boil.Infer())
	s.Require().NoError(err)

	ctx := context.Background()
	result := s.manager.robustCall(ctx, aq, nil)
	s.Equal(asynq.SkipRetry, result, "should skip retry for non-map params")
}

// TestFinalizeQueryRecordSetsCorrectStatus verifies that finalizeQueryRecord
// sets the correct status based on the response and error parameters.
func (s *asynquerySuite) TestFinalizeQueryRecordSetsCorrectStatus() {
	tests := []struct {
		name       string
		response   *jsonrpc.RPCResponse
		callErr    string
		wantStatus string
	}{
		{
			name:       "success",
			response:   &jsonrpc.RPCResponse{Result: json.RawMessage(`{"outputs":[]}`)},
			callErr:    "",
			wantStatus: models.AsynqueryStatusSucceeded,
		},
		{
			name:       "rpc error",
			response:   &jsonrpc.RPCResponse{Error: &jsonrpc.RPCError{Code: -1, Message: "test error"}},
			callErr:    "test error",
			wantStatus: models.AsynqueryStatusFailed,
		},
		{
			name:       "nil response with error string",
			response:   nil,
			callErr:    "network timeout",
			wantStatus: models.AsynqueryStatusFailed,
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			rb, _ := json.Marshal(jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
				"name": "finalize-test",
				"bid":  "0.01",
			}))
			aq := &models.Asynquery{
				ID:         randomdata.Alphanumeric(32),
				UserID:     s.userHelper.UserID(),
				UploadID:   randomdata.Alphanumeric(64),
				Status:     models.AsynqueryStatusReceived,
				ReadyToRun: true,
				Body:       null.JSONFrom(rb),
			}
			err := aq.Insert(s.userHelper.DB, boil.Infer())
			s.Require().NoError(err)

			ctx := context.Background()
			fErr := s.manager.finalizeQueryRecord(ctx, aq.ID, tt.response, tt.callErr)
			s.NoError(fErr)

			// Re-fetch and verify status.
			dbAq, err := models.Asynqueries(
				models.AsynqueryWhere.ID.EQ(aq.ID),
			).One(s.userHelper.DB)
			s.Require().NoError(err)
			s.Equal(tt.wantStatus, dbAq.Status, "status mismatch for %s", tt.name)
		})
	}
}

// Ensure unused imports are consumed.
var (
	_ = sql.ErrNoRows
	_ = context.Background
)
