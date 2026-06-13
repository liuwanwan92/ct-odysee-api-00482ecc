# V4 Publish Flow — Implementation Plan

## Overview

This plan addresses bugs, test gaps, and diagnostic logging deficiencies identified in the V4 publish flow: **Upload Service → Forklift (blob processing) → Asynquery (SDK call)**. The fixes are ordered by severity and dependency.

---

## 1. Bug Fixes

### Bug 1: Silent error swallow in `robustCall` RPC-error branch

**File:** `app/asynquery/asynquery.go`
**Function:** `robustCall()` (line ~489)
**Severity:** Critical

**Problem:**
When the SDK returns a JSON-RPC error (as opposed to a network error), the code calls `m.finalizeQueryRecord()` but discards its return value. The subsequent `if err != nil` check references the stale `err` variable from `caller.Call()` (which is `nil` in this branch), so a DB-update failure after an RPC error is silently ignored. The query stays in `received` state forever, causing inconsistent polling responses.

**Current code (lines 489-498):**
```go
if res.Error != nil {
    QueriesErrored.Inc()
    log.Warn(sdkClientError.Error(), "err", res.Error.Message)
    m.finalizeQueryRecord(ctx, aq.ID, res, res.Error.Message)  // return value DISCARDED
    if err != nil {  // BUG: checks stale `err` from caller.Call(), always nil here
        log.Warn("failed to finalize query record", "err", err)
        return err
    }
    return asynq.SkipRetry
}
```

**Fix:**
Capture the return value of `finalizeQueryRecord` into a new variable and handle its failure:

```go
if res.Error != nil {
    QueriesErrored.Inc()
    log.Warn(sdkClientError.Error(), "err", res.Error.Message)
    fErr := m.finalizeQueryRecord(ctx, aq.ID, res, res.Error.Message)
    if fErr != nil {
        log.Error("failed to finalize query record after RPC error",
            "err", fErr, "query_id", aq.ID, "rpc_error", res.Error.Message)
        return fErr  // let asynq retry the task
    }
    return asynq.SkipRetry
}
```

**Rationale:** If the DB update fails, returning the error allows asynq to retry the task per its retry policy. If the DB update succeeds but the SDK reported an error, we skip retry (the RPC error is deterministic).

---

### Bug 2: `RetryDelay()` dead code in Forklift

**File:** `apps/forklift/forklift.go`
**Function:** `Launcher.Build()` (line ~182) and `Forklift.RetryDelay()` (line ~527)
**Severity:** Medium

**Problem:**
`Forklift.RetryDelay()` implements smart backoff (10s default, `n * minute` for reflector errors), but it is never wired to the asynq server. The `Build()` method creates the queue without passing `queue.WithDelayFunc()`, so all retries use asynq's default exponential backoff instead of the custom logic.

**Current code in `Build()` (lines 209-212):**
```go
taskQueue, err := queue.NewWithResponses(
    l.requestsConnURL, l.responsesConnURL,
    queue.WithConcurrency(l.concurrency),
    queue.WithLogger(l.logger))
```

**Fix:**
After the `Forklift` struct is constructed, register its `RetryDelay` as the queue's delay function. Since `Forklift` is created after the queue in the current code, we need to restructure slightly:

```go
taskQueue, err := queue.NewWithResponses(
    l.requestsConnURL, l.responsesConnURL,
    queue.WithConcurrency(l.concurrency),
    queue.WithLogger(l.logger),
    queue.WithDelayFunc(forklift.RetryDelay))
```

This requires constructing the `Forklift` struct *before* the queue, or using a two-phase initialization. The cleanest approach:

1. Move `Forklift` construction before `queue.NewWithResponses()`.
2. Pass `forklift.RetryDelay` to the queue constructor via `WithDelayFunc`.
3. Assign the queue to `forklift.queue` after creation.

**Concrete change to `Build()`:**

```go
forklift := &Forklift{
    analyzer:      analyzer,
    blobPath:      l.blobPath,
    logger:        l.logger,
    retriever:     l.retriever,
    httpRetriever: l.httpRetriever,
    store:         store,
    queries:       database.New(l.db),
}
l.forklift = forklift

taskQueue, err := queue.NewWithResponses(
    l.requestsConnURL, l.responsesConnURL,
    queue.WithConcurrency(l.concurrency),
    queue.WithLogger(l.logger),
    queue.WithDelayFunc(forklift.RetryDelay))
if err != nil {
    return nil, fmt.Errorf("unable to initialize queue: %w", err)
}
forklift.queue = taskQueue
```

---

### Bug 3: Upload orphaned when Forklift enqueue fails after DB commit

**File:** `apps/uploads/uploads.go`
**Function:** `listenToHooks()` → `CompleteUploads` hook (lines 431-462)
**Severity:** High

**Problem:**
When `MarkUploadCompleted` succeeds (DB says "completed") but `notifier.UploadReceived()` fails (Redis enqueue fails), the upload is permanently orphaned. There is no retry, no reconciliation, and no alert. The client sees the upload as "completed" but Forklift never processes it.

**Current code:**
```go
err := h.queries.MarkUploadCompleted(context.Background(), p)
if err != nil {
    // handled: logs and returns
    return
}
// ...
err = h.notifier.UploadReceived(uid, event.Upload.ID, ...)
if err != nil {
    h.logger.Warn("completing upload failed", ...)
    redisErrors.Inc()
    return  // BUG: upload is now stuck in "completed" with no forklift task
}
```

**Fix:**
Add a background reconciliation loop that periodically scans for uploads in `completed` state that have no corresponding Forklift task, and re-enqueues them. Additionally, add immediate retry logic in the hook handler.

**Step A — Immediate retry with backoff in the hook handler:**

Replace the single-shot enqueue with a short retry loop:

```go
if h.notifier == nil {
    return
}

var enqueueErr error
for attempt := 0; attempt < 3; attempt++ {
    enqueueErr = h.notifier.UploadReceived(
        uid,
        event.Upload.ID,
        event.Upload.MetaData["filename"],
        tasks.FileLocationS3{
            Key:    p.Key,
            Bucket: h.s3bucket,
        })
    if enqueueErr == nil {
        break
    }
    h.logger.Warn("forklift enqueue attempt failed",
        "user_id", uid, "upload_id", event.Upload.ID,
        "attempt", attempt+1, "err", enqueueErr)
    time.Sleep(time.Duration(attempt+1) * 500 * time.Millisecond)
}
if enqueueErr != nil {
    h.logger.Error("forklift enqueue permanently failed after retries",
        "user_id", uid, "upload_id", event.Upload.ID, "err", enqueueErr)
    redisErrors.Inc()
    monitor.ErrorToSentry(
        fmt.Errorf("upload %s orphaned: forklift enqueue failed: %w", event.Upload.ID, enqueueErr),
        map[string]string{"user_id": fmt.Sprintf("%d", uid), "upload_id": event.Upload.ID},
    )
    return
}
```

**Step B — Background reconciliation goroutine:**

Add a method `reconcileOrphanedUploads()` to `Handler` that:
1. Queries the DB for uploads in `completed` status that are older than 5 minutes and not in `processed` status.
2. For each orphaned upload, calls `notifier.UploadReceived()` to re-enqueue.
3. Runs on a 2-minute interval via a goroutine started in `BuildHandler()`.

```go
func (h *Handler) reconcileOrphanedUploads(ctx context.Context) {
    uploads, err := h.queries.GetStaleCompletedUploads(ctx, database.GetStaleCompletedUploadsParams{
        Status:   database.UploadStatusCompleted,
        Interval: 5 * time.Minute,
    })
    if err != nil {
        h.logger.Warn("reconciliation query failed", "err", err)
        return
    }
    for _, u := range uploads {
        err := h.notifier.UploadReceived(u.UserID, u.ID, u.Filename, tasks.FileLocationS3{
            Key:    u.Key,
            Bucket: h.s3bucket,
        })
        if err != nil {
            h.logger.Warn("reconciliation enqueue failed",
                "upload_id", u.ID, "user_id", u.UserID, "err", err)
        } else {
            h.logger.Info("reconciliation re-enqueued orphaned upload",
                "upload_id", u.ID, "user_id", u.UserID)
        }
    }
}
```

**Step C — New sqlc query:**

Add to `apps/uploads/database/queries/upload.sql`:
```sql
-- name: GetStaleCompletedUploads :many
SELECT id, user_id, filename, key
FROM uploads
WHERE status = 'completed'
  AND updated_at < NOW() - INTERVAL '5 minutes'
ORDER BY updated_at ASC
LIMIT 100;
```

Then run `sqlc generate` to produce the Go code.

---

## 2. Regression Tests

All new tests go in the existing test files alongside the code they test. Tests requiring a real DB should use the existing `e2etest.UserTestHelper` and `e2etest` infrastructure. Tests not requiring a DB should use mocks/interfaces.

### Test 2.1: Concurrent duplicate submission (asynquery)

**File:** `app/asynquery/asynquery_test.go`
**Function:** `TestConcurrentDuplicateCall`

**What to test:**
- Launch N goroutines (e.g., 20) that all call `manager.Call()` simultaneously with the same `uploadID`.
- After all goroutines complete, assert exactly 1 asynquery row exists for that `uploadID`.
- Assert the returned `*models.Asynquery` is non-nil and has status `received`.

```go
func (s *asynquerySuite) TestConcurrentDuplicateCall() {
    uploadID := randomdata.Alphanumeric(64)
    req := jsonrpc.NewRequest(query.MethodStreamCreate, map[string]any{
        "name":        "concurrent-test",
        "bid":         "0.01",
        FilePathParam: "https://uploads.odysee.com/v1/uploads/" + uploadID,
    })

    const N = 20
    var wg sync.WaitGroup
    results := make([]*models.Asynquery, N)
    errors := make([]error, N)

    for i := 0; i < N; i++ {
        wg.Add(1)
        go func(idx int) {
            defer wg.Done()
            aq, err := s.manager.Call(s.userHelper.UserID(), req)
            results[idx] = aq
            errors[idx] = err
        }(i)
    }
    wg.Wait()

    // At most one error should be non-nil (all should succeed due to idempotency)
    successCount := 0
    for _, err := range errors {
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
    s.EqualValues(1, len(aqs), "exactly one asynquery row should exist")
}
```

### Test 2.2: Concurrent polling of the same query

**File:** `app/asynquery/asynquery_test.go`
**Function:** `TestConcurrentPolling`

**What to test:**
- Create an asynquery record directly in DB with status `received`.
- Launch N goroutines that all call `getQueryRecord()` concurrently.
- Assert all goroutines return the same record with consistent state.
- Then update the record to `succeeded` and repeat — all polls should see `succeeded`.

### Test 2.3: Timeout/cancellation during processing

**File:** `app/asynquery/asynquery_test.go`
**Function:** `TestCallContextCancellation`

**What to test:**
- Create a context with a short timeout (e.g., 50ms).
- Call `robustCall()` with a mock SDK caller that sleeps for 5 seconds.
- Assert the function returns an error (context deadline exceeded or similar).
- Assert the asynquery record remains in `received` state (not finalized).

### Test 2.4: Service restart and old task querying

**File:** `app/asynquery/asynquery_test.go`
**Function:** `TestQueryAfterServiceRestart`

**What to test:**
- Insert asynquery records in various states: `received`, `succeeded`, `failed`.
- Create a new `CallManager` instance (simulating restart).
- Call `getQueryRecord()` for each record.
- Assert: `received` records are returned correctly (client can poll), `succeeded` records return their response, `failed` records return their error.
- Call `Call()` with the same `uploadID` as a `received` record — should be idempotent.
- Call `Call()` with the same `uploadID` as a `failed` record — should create a new record.

### Test 2.5: `handleMergeTx` state transitions

**File:** `app/asynquery/asynquery_test.go`
**Function:** `TestHandleMergeTx`

**What to test — a table-driven test with these cases:**

| Case | Initial State | Expected Outcome |
|------|--------------|------------------|
| `ready_to_run=false`, `file_ready=false` | Draft query exists | Sets `file_ready=true`, stores `file_meta`, returns `shouldFireSDK=false` |
| `ready_to_run=true`, `file_ready=false` | Committed query awaiting file | Sets `file_ready=true`, returns `shouldFireSDK=true` |
| `ready_to_run=true`, `file_ready=true` | Already complete (race) | Returns `shouldFireSDK=false` (idempotent) |
| `status=succeeded` | Already succeeded | Returns `shouldFireSDK=false`, no update |
| `status=failed` | Previously failed | Returns `shouldFireSDK=false` (new call needed) |
| No matching record | Upload without query | Returns error |

### Test 2.6: `robustCall` error paths

**File:** `app/asynquery/asynquery_test.go`
**Function:** `TestRobustCallErrors`

**What to test — table-driven:**

| Case | Mock Behavior | Expected Result |
|------|--------------|-----------------|
| Network error | `caller.Call()` returns `(nil, net.ErrClosed)` | Returns `sdkNetError`, record stays `received` (allows retry) |
| RPC error + finalize succeeds | `caller.Call()` returns `(res{Error: ...}, nil)` | Returns `asynq.SkipRetry`, record set to `failed` |
| RPC error + finalize fails | `caller.Call()` returns `(res{Error: ...}, nil)`, DB is broken | Returns the finalize error (allows retry) — **this is the regression test for Bug 1** |
| Success | `caller.Call()` returns `(res{Result: ...}, nil)` | Returns `nil`, record set to `succeeded` |
| User not found | DB has no user row | Returns `asynq.SkipRetry` |
| Invalid body | `aq.Body` contains invalid JSON | Returns `asynq.SkipRetry` |

### Test 2.7: Forklift `RetryDelay` backoff

**File:** `apps/forklift/forklift_test.go`
**Function:** `TestRetryDelay`

**What to test:**
```go
func TestRetryDelay(t *testing.T) {
    f := &Forklift{}

    // Default delay: 10 seconds
    d := f.RetryDelay(1, errors.New("some error"), nil)
    assert.Equal(t, 10*time.Second, d)

    // Reflector error: n * minute
    d = f.RetryDelay(1, ErrReflector, nil)
    assert.Equal(t, 1*time.Minute, d)
    d = f.RetryDelay(3, ErrReflector, nil)
    assert.Equal(t, 3*time.Minute, d)

    // Wrapped reflector error
    d = f.RetryDelay(2, fmt.Errorf("wrapped: %w", ErrReflector), nil)
    assert.Equal(t, 2*time.Minute, d)
}
```

### Test 2.8: Upload hook enqueue failure recovery

**File:** `apps/uploads/uploads_test.go`
**Function:** `TestCompleteUploadEnqueueFailure`

**What to test:**
- Mock the notifier to fail on the first 2 calls and succeed on the 3rd.
- Trigger the `CompleteUploads` hook.
- Assert the upload is eventually enqueued (retry succeeds).
- Then test with a notifier that always fails — assert Sentry is notified and error is logged.

---

## 3. Diagnostic Logging Additions

All logging uses the existing `logging.KVLogger` interface. Add structured key-value pairs for traceability.

### 3.1 `callUploadTx` state transitions

**File:** `app/asynquery/asynquery.go`
**Function:** `callUploadTx()`

Add log entries at each branch decision point:

```go
// After loading existing record (before switch):
log.Info("callUploadTx: existing record found",
    "id", aq.ID, "user_id", userID, "upload_id", uploadID,
    "status", aq.Status, "ready_to_run", aq.ReadyToRun,
    "file_ready", aq.FileReady, "defer_run", deferRun)

// In the "received + !ready_to_run" branch, after update:
log.Info("callUploadTx: draft promoted to ready",
    "id", aq.ID, "user_id", userID, "should_enqueue", shouldEnqueue)

// In the "failed" branch:
log.Info("callUploadTx: creating new record after previous failure",
    "old_id", aq.ID, "new_id", newAq.ID, "user_id", userID)
```

### 3.2 `handleMergeTx` state transitions

**File:** `app/asynquery/asynquery.go`
**Function:** `handleMergeTx()`

Add log entries:

```go
// After loading record:
log.Info("handleMergeTx: record loaded",
    "id", aq.ID, "upload_id", payload.UploadID,
    "status", aq.Status, "ready_to_run", aq.ReadyToRun,
    "file_ready", aq.FileReady)

// In the !ready_to_run branch (storing file_meta):
log.Info("handleMergeTx: file_ready set, awaiting commit signal",
    "id", aq.ID, "upload_id", payload.UploadID)

// In the already-succeeded branch:
log.Info("handleMergeTx: dropping done-event for succeeded record",
    "id", aq.ID, "upload_id", payload.UploadID)

// In the fire-SDK branch:
log.Info("handleMergeTx: ready to fire SDK call",
    "id", aq.ID, "upload_id", payload.UploadID)
```

### 3.3 `robustCall` error paths

**File:** `app/asynquery/asynquery.go`
**Function:** `robustCall()`

Enhance existing log entries with more context:

```go
// On network error (line ~475):
log.Warn("SDK network error, will retry",
    "err", err, "query_id", aq.ID, "user_id", aq.UserID,
    "sdk_address", sdkAddress, "method", request.Method)

// On RPC error (line ~491):
log.Warn("SDK returned RPC error",
    "query_id", aq.ID, "user_id", aq.UserID,
    "rpc_error_code", res.Error.Code,
    "rpc_error_message", res.Error.Message,
    "method", request.Method)

// On finalize failure after RPC error (the bug fix area):
log.Error("DB finalize failed after SDK RPC error",
    "query_id", aq.ID, "user_id", aq.UserID,
    "finalize_err", fErr, "rpc_error", res.Error.Message)

// On success:
log.Info("async query completed successfully",
    "query_id", aq.ID, "user_id", aq.UserID,
    "method", request.Method, "duration_ms", time.Since(t).Milliseconds())
```

### 3.4 Upload hook context

**File:** `apps/uploads/uploads.go`
**Function:** `listenToHooks()` → `CompleteUploads` handler

Enhance error and success logs:

```go
// On DB success, before enqueue:
h.logger.Info("upload marked completed in DB, notifying forklift",
    "user_id", uid, "upload_id", event.Upload.ID,
    "filename", event.Upload.MetaData["filename"],
    "size", event.Upload.Size, "s3_key", p.Key)

// On enqueue failure (after retry exhaustion):
h.logger.Error("upload orphaned: forklift enqueue failed after retries",
    "user_id", uid, "upload_id", event.Upload.ID,
    "filename", event.Upload.MetaData["filename"],
    "attempts", maxAttempts, "err", enqueueErr)
```

### 3.5 Forklift processing milestones

**File:** `apps/forklift/forklift.go`
**Functions:** `HandleUpload()`, `HandleURL()`

Add milestone logs at each pipeline step:

```go
log.Info("forklift: processing started",
    "upload_id", payload.UploadID, "user_id", payload.UserID,
    "source", "s3", "key", payload.FileLocation.Key)

// After analyze:
log.Info("forklift: file analyzed",
    "upload_id", payload.UploadID, "media_type", info.MediaType,
    "duration", info.Duration, "size", info.Size)

// After blob split:
log.Info("forklift: blobs created",
    "upload_id", payload.UploadID, "blob_count", blobCount,
    "sd_hash", sdHash)

// After reflector upload:
log.Info("forklift: reflector upload complete",
    "upload_id", payload.UploadID, "sd_hash", sdHash)

// After marking processed:
log.Info("forklift: processing complete",
    "upload_id", payload.UploadID, "user_id", payload.UserID,
    "sd_hash", sdHash, "duration_ms", time.Since(start).Milliseconds())
```

---

## 4. Backward Compatibility Verification

All changes must preserve the existing HTTP API contract. Specifically:

### 4.1 Response format guarantees

| Endpoint | Status Codes | Body Format |
|----------|-------------|-------------|
| `POST /api/v1/asynqueries/uploads/` | 200 | `{status, payload: {token, location}}` |
| `POST /api/v1/asynqueries/` | 200 | `{id, status, ...}` |
| `GET /api/v1/asynqueries/:id` | 200/204/404 | JSON-RPC response or empty |

### 4.2 Verification checklist

- [ ] **Bug 1 fix:** `robustCall` still returns `asynq.SkipRetry` on RPC error when finalize succeeds. The HTTP `Get` handler reads from DB, so the response format is unchanged. Only the retry behavior on finalize failure changes (previously silent, now retries).
- [ ] **Bug 2 fix:** `RetryDelay` only affects internal retry timing. No HTTP-facing change.
- [ ] **Bug 3 fix:** The `CompleteUploads` hook is internal (TUS callback). The HTTP response to the client (`POST /v1/uploads/`) is returned before this hook fires. The reconciliation goroutine is purely internal.
- [ ] **Logging changes:** All logging additions are server-side only. No changes to HTTP response bodies, headers, or status codes.
- [ ] **New DB query:** `GetStaleCompletedUploads` is a read-only query used by the reconciler. No schema changes required.

### 4.3 Integration test verification

After all changes, run the existing E2E test suite to confirm no regressions:

```bash
go test ./internal/e2etest/ -run TestPublishV4 -v -count=1
go test ./app/asynquery/ -v -count=1
go test ./apps/uploads/ -v -count=1
go test ./apps/forklift/ -v -count=1
```

---

## 5. Implementation Order

Execute in this order to minimize risk and allow incremental testing:

| Step | Task | Files Changed | Dependencies |
|------|------|--------------|--------------|
| 1 | Fix Bug 1: `robustCall` error swallow | `app/asynquery/asynquery.go` | None |
| 2 | Fix Bug 2: Wire `RetryDelay` in Forklift | `apps/forklift/forklift.go` | None |
| 3 | Add Test 2.6: `robustCall` error path tests | `app/asynquery/asynquery_test.go` | Step 1 |
| 4 | Add Test 2.7: `RetryDelay` unit test | `apps/forklift/forklift_test.go` | Step 2 |
| 5 | Add diagnostic logging (3.1–3.5) | `app/asynquery/asynquery.go`, `apps/forklift/forklift.go`, `apps/uploads/uploads.go` | Steps 1–2 |
| 6 | Fix Bug 3A: Immediate retry in upload hook | `apps/uploads/uploads.go` | Step 5 |
| 7 | Fix Bug 3B: Add sqlc query for stale uploads | `apps/uploads/database/queries/upload.sql` + `sqlc generate` | None |
| 8 | Fix Bug 3C: Reconciliation goroutine | `apps/uploads/uploads.go` | Steps 6–7 |
| 9 | Add Test 2.8: Upload enqueue failure test | `apps/uploads/uploads_test.go` | Steps 6–8 |
| 10 | Add Test 2.1: Concurrent duplicate calls | `app/asynquery/asynquery_test.go` | Step 1 |
| 11 | Add Test 2.2: Concurrent polling | `app/asynquery/asynquery_test.go` | None |
| 12 | Add Test 2.3: Timeout/cancellation | `app/asynquery/asynquery_test.go` | Step 1 |
| 13 | Add Test 2.4: Service restart | `app/asynquery/asynquery_test.go` | None |
| 14 | Add Test 2.5: `handleMergeTx` state transitions | `app/asynquery/asynquery_test.go` | Step 5 |
| 15 | Run full E2E suite, verify backward compat | All | Steps 1–14 |

---

## 6. Files Modified Summary

| File | Changes |
|------|---------|
| `app/asynquery/asynquery.go` | Bug 1 fix (line ~492), diagnostic logging (3.1, 3.2, 3.3) |
| `apps/forklift/forklift.go` | Bug 2 fix (line ~209), diagnostic logging (3.5) |
| `apps/uploads/uploads.go` | Bug 3 fix (lines ~445-461), reconciliation goroutine, diagnostic logging (3.4) |
| `apps/uploads/database/queries/upload.sql` | New query: `GetStaleCompletedUploads` |
| `apps/uploads/database/models.go` | Auto-generated by `sqlc generate` |
| `apps/uploads/database/queries.sql.go` | Auto-generated by `sqlc generate` |
| `app/asynquery/asynquery_test.go` | Tests 2.1–2.6 (6 new test functions) |
| `apps/forklift/forklift_test.go` | Test 2.7 (1 new test function) |
| `apps/uploads/uploads_test.go` | Test 2.8 (1 new test function) |
