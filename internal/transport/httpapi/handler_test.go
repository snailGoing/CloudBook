package httpapi_test

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/observability"
	"github.com/snailGoing/CloudBook/internal/routing"
	shelfsync "github.com/snailGoing/CloudBook/internal/sync"
	"github.com/snailGoing/CloudBook/internal/transport/httpapi"
)

const (
	testUserID   = "18446744073709551615"
	testDeviceID = "00112233-4455-4677-8899-aabbccddeeff"
)

func TestPullSerializesUint64IDsAndResponseMetadata(t *testing.T) {
	t.Parallel()
	service := &fakeService{pull: domain.PullPage{
		Page: 1, Mode: domain.SyncDelta, CacheVersion: uint64Pointer(17),
		Items: []domain.BookState{{BookID: ^uint64(0), LastChangeVersion: ^uint64(0), LastDeviceID: testDeviceID}},
	}}
	handler := httpapi.NewHandler(service, httpapi.NewTrustedHeaderIdentityProvider(), observability.NewMetrics())
	response := serve(handler, authenticatedRequest(http.MethodGet, "/api/v1/shelf/list?page=1&limit=1&cache_ver=16", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("GET list status = %d body = %s, want 200", response.Code, response.Body.String())
	}
	body := decodeBody(t, response)
	if body["request_id"] == "" || number(body["server_time_ms"]) <= 0 {
		t.Fatalf("GET list metadata = %#v, want request ID and server time", body)
	}
	if body["mode"] != "DELTA" || body["cache_ver"] != "17" || body["page"] != float64(1) {
		t.Fatalf("GET list body = %#v, want delta page 1 at version 17", body)
	}
	items := body["items"].([]any)
	item := items[0].(map[string]any)
	if item["book_id"] != testUserID || item["last_change_ver"] != testUserID {
		t.Fatalf("GET list item = %#v, want exact unsigned decimal IDs", item)
	}
	if service.pullRequest.Page != 1 || service.pullRequest.Limit != 1 || service.pullRequest.CacheVersion == nil || *service.pullRequest.CacheVersion != 16 {
		t.Fatalf("GET list service request = %#v, want parsed first page parameters", service.pullRequest)
	}
}

func TestPullRejectsMixedFirstAndNextPageParameters(t *testing.T) {
	t.Parallel()
	handler := httpapi.NewHandler(&fakeService{}, httpapi.NewTrustedHeaderIdentityProvider(), observability.NewMetrics())
	response := serve(handler, authenticatedRequest(http.MethodGet, "/api/v1/shelf/list?sync_id=aabb&page=2&limit=20", nil))

	assertError(t, response, http.StatusBadRequest, "INVALID_REQUEST")
}

func TestUpdateRejectsBodyDeviceMismatch(t *testing.T) {
	t.Parallel()
	service := &fakeService{}
	handler := httpapi.NewHandler(service, httpapi.NewTrustedHeaderIdentityProvider(), observability.NewMetrics())
	body := `{"device_id":"11112233-4455-4677-8899-aabbccddeeff","client_now_ms":6000,"items":[{"op_id":"00112233-4455-4677-8899-aabbccddeeff","book_id":"7","type":"REMOVE","changed_at_ms":5000}]}`
	response := serve(handler, authenticatedRequest(http.MethodPost, "/api/v1/shelf/update?cache_ver=0", strings.NewReader(body)))

	assertError(t, response, http.StatusForbidden, "SYNC_SESSION_FORBIDDEN")
	if service.uploadCalled {
		t.Fatal("POST update invoked the service after a body/device identity mismatch")
	}
}

func TestIdentityValidationSeparatesInvalidBodiesFromInvalidAuthentication(t *testing.T) {
	t.Parallel()
	service := &fakeService{}
	handler := httpapi.NewHandler(service, httpapi.NewTrustedHeaderIdentityProvider(), observability.NewMetrics())
	for _, body := range []string{
		`{}`,
		`{"device_id":null,"client_now_ms":6000,"items":[{"op_id":"00112233-4455-4677-8899-aabbccddeeff","book_id":"7","type":"REMOVE","changed_at_ms":5000}]}`,
		`{"device_id":"not-a-uuid","client_now_ms":6000,"items":[{"op_id":"00112233-4455-4677-8899-aabbccddeeff","book_id":"7","type":"REMOVE","changed_at_ms":5000}]}`,
	} {
		assertError(t, serve(handler, authenticatedRequest(http.MethodPost, "/api/v1/shelf/update?cache_ver=0", strings.NewReader(body))), http.StatusBadRequest, "INVALID_REQUEST")
	}
	for header, value := range map[string]string{"X-User-ID": "not-a-decimal-id", "X-Device-ID": "not-a-uuid"} {
		badIdentity := authenticatedRequest(http.MethodGet, "/api/v1/shelf/list?page=1&limit=1", nil)
		badIdentity.Header.Set(header, value)
		assertError(t, serve(handler, badIdentity), http.StatusUnauthorized, "UNAUTHORIZED")
	}
	if service.uploadCalled {
		t.Fatal("invalid body identity reached the sync service")
	}
}

func TestUpdateRejectsUnknownFieldsAndBodyOverLimit(t *testing.T) {
	t.Parallel()
	service := &fakeService{}
	handler := httpapi.NewHandler(service, httpapi.NewTrustedHeaderIdentityProvider(), observability.NewMetrics())
	unknown := `{"device_id":"00112233-4455-4677-8899-aabbccddeeff","client_now_ms":6000,"items":[],"user_id":"42"}`
	assertError(t, serve(handler, authenticatedRequest(http.MethodPost, "/api/v1/shelf/update?cache_ver=0", strings.NewReader(unknown))), http.StatusBadRequest, "INVALID_REQUEST")
	tooLarge := bytes.Repeat([]byte("x"), 1<<20+1)
	assertError(t, serve(handler, authenticatedRequest(http.MethodPost, "/api/v1/shelf/update?cache_ver=0", bytes.NewReader(tooLarge))), http.StatusRequestEntityTooLarge, "REQUEST_TOO_LARGE")
	if service.uploadCalled {
		t.Fatal("POST update invoked the service for malformed request bodies")
	}
}

func TestUpdateReturnsItemResultsAndErrorStatusMatrix(t *testing.T) {
	t.Parallel()
	requestBody := `{"device_id":"00112233-4455-4677-8899-aabbccddeeff","client_now_ms":6000,"items":[{"op_id":"00112233-4455-4677-8899-aabbccddeeff","book_id":"7","type":"REMOVE","changed_at_ms":5000}]}`
	for _, test := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{name: "stale version", err: domain.ErrCacheVersionStale, status: http.StatusConflict, code: "CACHE_VER_STALE"},
		{name: "sync busy", err: domain.ErrSyncBusy, status: http.StatusConflict, code: "SYNC_BUSY"},
		{name: "session forbidden", err: domain.ErrSyncSessionForbidden, status: http.StatusForbidden, code: "SYNC_SESSION_FORBIDDEN"},
		{name: "out of order", err: domain.ErrPageOutOfOrder, status: http.StatusConflict, code: "PAGE_OUT_OF_ORDER"},
		{name: "expired", err: domain.ErrSyncSessionExpired, status: http.StatusGone, code: "SYNC_SESSION_EXPIRED"},
		{name: "corrupted", err: domain.ErrSyncSessionCorrupted, status: http.StatusInternalServerError, code: "SYNC_SESSION_CORRUPTED"},
		{name: "result too large", err: domain.ErrSyncResultTooLarge, status: http.StatusRequestEntityTooLarge, code: "SYNC_RESULT_TOO_LARGE"},
		{name: "commit unknown", err: domain.ErrCommitUnknown, status: http.StatusServiceUnavailable, code: "COMMIT_UNKNOWN"},
		{name: "temporary", err: shelfsync.Temporary(errors.New("database unavailable")), status: http.StatusServiceUnavailable, code: "TEMPORARY_UNAVAILABLE"},
		{name: "internal", err: errors.New("unexpected"), status: http.StatusInternalServerError, code: "INTERNAL"},
	} {
		t.Run(test.name, func(t *testing.T) {
			service := &fakeService{uploadErr: test.err}
			handler := httpapi.NewHandler(service, httpapi.NewTrustedHeaderIdentityProvider(), observability.NewMetrics())
			assertError(t, serve(handler, authenticatedRequest(http.MethodPost, "/api/v1/shelf/update?cache_ver=8", strings.NewReader(requestBody))), test.status, test.code)
		})
	}

	service := &fakeService{upload: domain.UploadOutcome{CacheVersion: 9, ChangedStates: 1, Results: []domain.ItemResult{
		{OriginalIndex: 0, OpID: "00112233-4455-4677-8899-aabbccddeeff", Status: domain.InvalidTimestamp},
		{OriginalIndex: 1, OpID: "10112233-4455-4677-8899-aabbccddeeff", Status: domain.InvalidPosition},
	}}}
	handler := httpapi.NewHandler(service, httpapi.NewTrustedHeaderIdentityProvider(), observability.NewMetrics())
	response := serve(handler, authenticatedRequest(http.MethodPost, "/api/v1/shelf/update?cache_ver=8", strings.NewReader(requestBody)))
	if response.Code != http.StatusOK {
		t.Fatalf("POST update status = %d body = %s, want 200", response.Code, response.Body.String())
	}
	body := decodeBody(t, response)
	if body["cache_ver"] != "9" || len(body["item_results"].([]any)) != 2 {
		t.Fatalf("POST update body = %#v, want item results at version 9", body)
	}
	results := body["item_results"].([]any)
	first := results[0].(map[string]any)
	second := results[1].(map[string]any)
	if first["op_id"] != "00112233-4455-4677-8899-aabbccddeeff" || first["status"] != "INVALID_TIMESTAMP" || second["op_id"] != "10112233-4455-4677-8899-aabbccddeeff" || second["status"] != "INVALID_POSITION" {
		t.Fatalf("POST update item results = %#v, want exact operation IDs and statuses", results)
	}
	if !service.uploadCalled || service.uploadRequest.CacheVersion != 8 || service.uploadRequest.Items[0].BookID != 7 {
		t.Fatalf("POST update service request = %#v, want decimal cache and book IDs parsed", service.uploadRequest)
	}
}

func TestIdentityHealthReadinessAndMetrics(t *testing.T) {
	t.Parallel()
	metrics := observability.NewMetrics(observability.WithReadiness(fakeReadiness{err: errors.New("redis down")}))
	handler := httpapi.NewHandler(&fakeService{}, httpapi.NewIdentityProvider(false), metrics)
	assertError(t, serve(handler, httptest.NewRequest(http.MethodGet, "/api/v1/shelf/list?page=1&limit=1", nil)), http.StatusUnauthorized, "UNAUTHORIZED")
	if response := serve(handler, httptest.NewRequest(http.MethodGet, "/health/live", nil)); response.Code != http.StatusOK {
		t.Fatalf("GET live status = %d, want 200", response.Code)
	}
	if response := serve(handler, httptest.NewRequest(http.MethodGet, "/health/ready", nil)); response.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET ready status = %d, want 503", response.Code)
	}
	metricsOK := observability.NewMetrics()
	metricsHandler := httpapi.NewHandler(&fakeService{}, httpapi.NewIdentityProvider(false), metricsOK)
	if response := serve(metricsHandler, httptest.NewRequest(http.MethodGet, "/metrics", nil)); response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "bookshelf_http_requests_total") {
		t.Fatalf("GET metrics = %d %q, want Prometheus HTTP request metric", response.Code, response.Body.String())
	}
}

func TestDemoUIRequiresEnableOptionAndServesEmbeddedAssets(t *testing.T) {
	t.Parallel()
	disabled := httpapi.NewHandler(&fakeService{}, httpapi.NewIdentityProvider(false), observability.NewMetrics())
	assertError(t, serve(disabled, httptest.NewRequest(http.MethodGet, "/demo", nil)), http.StatusNotFound, "NOT_FOUND")

	enabled := httpapi.NewHandler(&fakeService{}, httpapi.NewIdentityProvider(false), observability.NewMetrics(), httpapi.WithDemoUI(true))
	for _, test := range []struct {
		path        string
		contentType string
		body        string
	}{
		{path: "/demo?device=A&user_id=9000000000001", contentType: "text/html", body: "CloudBook"},
		{path: "/demo/", contentType: "text/html", body: "CloudBook"},
		{path: "/demo/app.css", contentType: "text/css"},
		{path: "/demo/app.mjs", contentType: "text/javascript"},
		{path: "/demo/sync.mjs", contentType: "text/javascript"},
		{path: "/demo/default-cover.png", contentType: "image/png"},
	} {
		response := serve(enabled, httptest.NewRequest(http.MethodGet, test.path, nil))
		if response.Code != http.StatusOK || !strings.HasPrefix(response.Header().Get("Content-Type"), test.contentType) || (test.body != "" && !strings.Contains(response.Body.String(), test.body)) {
			t.Fatalf("GET %s = status %d, type %q, body %q", test.path, response.Code, response.Header().Get("Content-Type"), response.Body.String())
		}
	}
	assertError(t, serve(enabled, httptest.NewRequest(http.MethodGet, "/demo/missing.js", nil)), http.StatusNotFound, "NOT_FOUND")
	response := serve(enabled, httptest.NewRequest(http.MethodPost, "/demo", nil))
	assertError(t, response, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED")
	if allow := response.Header().Get("Allow"); allow != http.MethodGet {
		t.Fatalf("POST /demo Allow = %q, want GET", allow)
	}
}

func TestDemoDocumentExposesAccessibleDualDeviceWorkflow(t *testing.T) {
	t.Parallel()
	handler := httpapi.NewHandler(&fakeService{}, httpapi.NewIdentityProvider(false), observability.NewMetrics(), httpapi.WithDemoUI(true))
	document := serve(handler, httptest.NewRequest(http.MethodGet, "/demo?device=A&user_id=9000000000001", nil))
	if document.Code != http.StatusOK {
		t.Fatalf("GET /demo status = %d, want 200", document.Code)
	}
	for _, fragment := range []string{
		`name="viewport"`,
		`id="device-name"`,
		`id="account-id"`,
		`id="sync-button"`,
		`id="peer-button"`,
		`id="book-list"`,
		`id="add-button"`,
		`id="book-dialog"`,
		`id="activity-status"`,
		`type="module"`,
	} {
		if !strings.Contains(document.Body.String(), fragment) {
			t.Fatalf("GET /demo body missing %q", fragment)
		}
	}

	stylesheet := serve(handler, httptest.NewRequest(http.MethodGet, "/demo/app.css", nil))
	for _, behavior := range []string{"@media (max-width: 640px)", "@media (prefers-reduced-motion: reduce)", "touch-action", "safe-area-inset-bottom"} {
		if !strings.Contains(stylesheet.Body.String(), behavior) {
			t.Fatalf("demo stylesheet missing responsive behavior %q", behavior)
		}
	}
}

func TestStorageFailuresBecomeUnavailableAndOnlyRedisIncrementsRedisMetric(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name           string
		service        *shelfsync.Service
		status         int
		code           string
		wantRedisError string
	}{
		{
			name:           "temporary mysql",
			service:        shelfsync.NewService(boundaryRouter{}, &boundaryRepository{loadErr: driver.ErrBadConn}, &boundarySessions{}),
			status:         http.StatusServiceUnavailable,
			code:           "TEMPORARY_UNAVAILABLE",
			wantRedisError: "bookshelf_pull_redis_errors_total 0",
		},
		{
			name:           "temporary redis create",
			service:        shelfsync.NewService(boundaryRouter{}, &boundaryRepository{projection: domain.PullProjection{Mode: domain.SyncFull, TargetVersion: 2, States: []domain.BookState{{BookID: 1}, {BookID: 2}}}}, &boundarySessions{createErr: &net.DNSError{IsTimeout: true}}),
			status:         http.StatusServiceUnavailable,
			code:           "TEMPORARY_UNAVAILABLE",
			wantRedisError: "bookshelf_pull_redis_errors_total 1",
		},
		{
			name:           "permanent mysql",
			service:        shelfsync.NewService(boundaryRouter{}, &boundaryRepository{loadErr: errors.New("invalid generated table")}, &boundarySessions{}),
			status:         http.StatusInternalServerError,
			code:           "INTERNAL",
			wantRedisError: "bookshelf_pull_redis_errors_total 0",
		},
		{
			name:           "permanent redis create",
			service:        shelfsync.NewService(boundaryRouter{}, &boundaryRepository{projection: domain.PullProjection{Mode: domain.SyncFull, TargetVersion: 2, States: []domain.BookState{{BookID: 1}, {BookID: 2}}}}, &boundarySessions{createErr: errors.New("corrupt page codec")}),
			status:         http.StatusInternalServerError,
			code:           "INTERNAL",
			wantRedisError: "bookshelf_pull_redis_errors_total 1",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			metrics := observability.NewMetrics()
			handler := httpapi.NewHandler(test.service, httpapi.NewTrustedHeaderIdentityProvider(), metrics)
			assertError(t, serve(handler, authenticatedRequest(http.MethodGet, "/api/v1/shelf/list?page=1&limit=1", nil)), test.status, test.code)
			metricsResponse := serve(handler, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			if !strings.Contains(metricsResponse.Body.String(), test.wantRedisError) {
				t.Fatalf("GET metrics = %q, want %q", metricsResponse.Body.String(), test.wantRedisError)
			}
		})
	}
}

func TestUnknownRoutesAndMethodsReturnJSONMetadataAndStableMetrics(t *testing.T) {
	t.Parallel()
	metrics := observability.NewMetrics()
	handler := httpapi.NewHandler(&fakeService{}, httpapi.NewTrustedHeaderIdentityProvider(), metrics)
	assertError(t, serve(handler, httptest.NewRequest(http.MethodGet, "/api/v1/unknown", nil)), http.StatusNotFound, "NOT_FOUND")
	assertError(t, serve(handler, httptest.NewRequest(http.MethodPost, "/api/v1/shelf/list?page=1&limit=1", nil)), http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED")
	metricsResponse := serve(handler, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, expected := range []string{
		`bookshelf_http_requests_total{code="NOT_FOUND",method="GET",route="not_found",status="404"} 1`,
		`bookshelf_http_requests_total{code="METHOD_NOT_ALLOWED",method="POST",route="shelf_list",status="405"} 1`,
	} {
		if !strings.Contains(metricsResponse.Body.String(), expected) {
			t.Fatalf("GET metrics = %q, want %q", metricsResponse.Body.String(), expected)
		}
	}
}

func TestRequestLogIsStructuredAndRedactsHeadersAndBody(t *testing.T) {
	const secretTitle = "private bookshelf title"
	const secretToken = "Bearer private-token"
	var logs bytes.Buffer
	logger := observability.NewJSONLogger(&logs, "bookshelf-api")
	service := &fakeService{upload: domain.UploadOutcome{CacheVersion: 1}}
	handler := httpapi.NewHandler(service, httpapi.NewTrustedHeaderIdentityProvider(), observability.NewMetrics(), httpapi.WithLogger(logger))
	body := `{"device_id":"` + testDeviceID + `","client_now_ms":6000,"items":[{"op_id":"00112233-4455-4677-8899-aabbccddeeff","book_id":"7","type":"ADD","changed_at_ms":5000,"book_name":"` + secretTitle + `","author":"private author"}]}`
	request := authenticatedRequest(http.MethodPost, "/api/v1/shelf/update?cache_ver=0", strings.NewReader(body))
	request.Header.Set("Authorization", secretToken)
	response := serve(handler, request)
	if response.Code != http.StatusOK {
		t.Fatalf("POST update status = %d body=%s, want 200", response.Code, response.Body.String())
	}

	var entry map[string]any
	if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
		t.Fatalf("decode request log %q: %v", logs.String(), err)
	}
	if entry["process"] != "bookshelf-api" || entry["msg"] != "bookshelf request complete" || entry["route"] != "shelf_update" || entry["status"] != float64(http.StatusOK) || entry["code"] != "OK" || entry["request_id"] == "" {
		t.Fatalf("request log = %#v, want structured allowlisted fields", entry)
	}
	for _, forbidden := range []string{secretTitle, secretToken, testDeviceID, "private author", body} {
		if strings.Contains(logs.String(), forbidden) {
			t.Fatalf("request log leaked %q: %s", forbidden, logs.String())
		}
	}
}

func TestUpdateEnforcesBatchBoundsAndExportsUploadMetrics(t *testing.T) {
	t.Parallel()
	metrics := observability.NewMetrics()
	service := &fakeService{upload: domain.UploadOutcome{CacheVersion: 9, ChangedStates: 1, Results: []domain.ItemResult{
		{OpID: "00112233-4455-4677-8899-aabbccddeeff", Status: domain.AppliedClientWins},
		{OpID: "10112233-4455-4677-8899-aabbccddeeff", Status: domain.AppliedClientWins},
	}}}
	handler := httpapi.NewHandler(service, httpapi.NewTrustedHeaderIdentityProvider(), metrics)
	assertError(t, serve(handler, authenticatedRequest(http.MethodPost, "/api/v1/shelf/update?cache_ver=8", strings.NewReader(uploadJSON(0)))), http.StatusBadRequest, "INVALID_REQUEST")
	assertError(t, serve(handler, authenticatedRequest(http.MethodPost, "/api/v1/shelf/update?cache_ver=8", strings.NewReader(uploadJSON(201)))), http.StatusRequestEntityTooLarge, "BATCH_LIMIT_EXCEEDED")
	response := serve(handler, authenticatedRequest(http.MethodPost, "/api/v1/shelf/update?cache_ver=8", strings.NewReader(uploadJSON(200))))
	if response.Code != http.StatusOK {
		t.Fatalf("POST update with 200 items status = %d body = %s, want 200", response.Code, response.Body.String())
	}
	service.uploadErr = domain.ErrCacheVersionStale
	assertError(t, serve(handler, authenticatedRequest(http.MethodPost, "/api/v1/shelf/update?cache_ver=8", strings.NewReader(uploadJSON(1)))), http.StatusConflict, "CACHE_VER_STALE")
	service.uploadErr = domain.ErrSyncBusy
	assertError(t, serve(handler, authenticatedRequest(http.MethodPost, "/api/v1/shelf/update?cache_ver=8", strings.NewReader(uploadJSON(1)))), http.StatusConflict, "SYNC_BUSY")
	metricsResponse := serve(handler, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, expected := range []string{
		"bookshelf_upload_batch_items_sum 200",
		"bookshelf_upload_changes_total 1",
		"bookshelf_upload_version_conflicts_total 1",
		"bookshelf_upload_lock_conflicts_total 1",
	} {
		if !strings.Contains(metricsResponse.Body.String(), expected) {
			t.Fatalf("GET metrics = %q, want %q", metricsResponse.Body.String(), expected)
		}
	}
}

func TestExpectedSessionErrorsKeepStableResponsesWithoutRedisErrorMetrics(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{name: "forbidden", err: domain.ErrSyncSessionForbidden, status: http.StatusForbidden, code: "SYNC_SESSION_FORBIDDEN"},
		{name: "expired", err: domain.ErrSyncSessionExpired, status: http.StatusGone, code: "SYNC_SESSION_EXPIRED"},
		{name: "out of order", err: domain.ErrPageOutOfOrder, status: http.StatusConflict, code: "PAGE_OUT_OF_ORDER"},
	} {
		t.Run(test.name, func(t *testing.T) {
			metrics := observability.NewMetrics()
			service := shelfsync.NewService(boundaryRouter{}, &boundaryRepository{}, &boundarySessions{nextErr: test.err})
			handler := httpapi.NewHandler(service, httpapi.NewTrustedHeaderIdentityProvider(), metrics)
			syncID := "00112233445566778899aabbccddeeff"
			assertError(t, serve(handler, authenticatedRequest(http.MethodGet, "/api/v1/shelf/list?sync_id="+syncID+"&page=2", nil)), test.status, test.code)
			metricsResponse := serve(handler, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			if !strings.Contains(metricsResponse.Body.String(), "bookshelf_pull_redis_errors_total 0") {
				t.Fatalf("GET metrics = %q, want no Redis infrastructure error", metricsResponse.Body.String())
			}
		})
	}
}

func TestCorruptedSessionPullReturnsStableErrorWithoutRedisInfrastructureMetric(t *testing.T) {
	t.Parallel()
	metrics := observability.NewMetrics()
	service := shelfsync.NewService(boundaryRouter{}, &boundaryRepository{}, &boundarySessions{nextErr: domain.ErrSyncSessionCorrupted})
	handler := httpapi.NewHandler(service, httpapi.NewTrustedHeaderIdentityProvider(), metrics)
	syncID := "00112233445566778899aabbccddeeff"
	assertError(t, serve(handler, authenticatedRequest(http.MethodGet, "/api/v1/shelf/list?sync_id="+syncID+"&page=2", nil)), http.StatusInternalServerError, "SYNC_SESSION_CORRUPTED")
	metricsResponse := serve(handler, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(metricsResponse.Body.String(), "bookshelf_pull_redis_errors_total 0") {
		t.Fatalf("GET metrics = %q, want no Redis infrastructure error", metricsResponse.Body.String())
	}
}

type fakeService struct {
	pull          domain.PullPage
	pullErr       error
	upload        domain.UploadOutcome
	uploadErr     error
	pullRequest   shelfsync.PullRequest
	uploadRequest domain.UploadRequest
	uploadCalled  bool
}

func (s *fakeService) Pull(_ context.Context, _ domain.Identity, request shelfsync.PullRequest) (domain.PullPage, error) {
	s.pullRequest = request
	return s.pull, s.pullErr
}

func (s *fakeService) Upload(_ context.Context, _ domain.Identity, request domain.UploadRequest) (domain.UploadOutcome, error) {
	s.uploadCalled = true
	s.uploadRequest = request
	return s.upload, s.uploadErr
}

type fakeReadiness struct{ err error }

func (r fakeReadiness) Ready(context.Context) error { return r.err }

func authenticatedRequest(method, path string, body interface{ Read([]byte) (int, error) }) *http.Request {
	req := httptest.NewRequest(method, path, body)
	req.Header.Set("X-User-ID", testUserID)
	req.Header.Set("X-Device-ID", testDeviceID)
	return req
}

func serve(handler http.Handler, request *http.Request) *httptest.ResponseRecorder {
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func decodeBody(t *testing.T, response *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode JSON response %q: %v", response.Body.String(), err)
	}
	return body
}

func assertError(t *testing.T, response *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	if response.Code != status {
		t.Fatalf("status = %d body = %s, want %d", response.Code, response.Body.String(), status)
	}
	body := decodeBody(t, response)
	if body["code"] != code || body["request_id"] == "" || number(body["server_time_ms"]) <= 0 {
		t.Fatalf("error body = %#v, want code %q plus response metadata", body, code)
	}
}

func number(value any) float64 {
	result, _ := value.(float64)
	return result
}

func uint64Pointer(value uint64) *uint64 { return &value }

func uploadJSON(items int) string {
	var body strings.Builder
	body.WriteString(`{"device_id":"00112233-4455-4677-8899-aabbccddeeff","client_now_ms":6000,"items":[`)
	for index := 0; index < items; index++ {
		if index > 0 {
			body.WriteByte(',')
		}
		body.WriteString(`{"op_id":"00112233-4455-4677-8899-aabbccddeeff","book_id":"7","type":"REMOVE","changed_at_ms":5000}`)
	}
	body.WriteString(`]}`)
	return body.String()
}

type boundaryRouter struct{}

func (boundaryRouter) Route(uint64) routing.Route { return routing.Route{ClusterID: "0", SlotID: 1} }

type boundaryRepository struct {
	projection domain.PullProjection
	loadErr    error
}

func (*boundaryRepository) EnsureAccount(context.Context, routing.Route, uint64) error { return nil }

func (repository *boundaryRepository) LoadPull(context.Context, routing.Route, uint64, *uint64) (domain.PullProjection, error) {
	return repository.projection, repository.loadErr
}

func (*boundaryRepository) Upload(context.Context, routing.Route, uint64, domain.NormalizedUpload) (domain.UploadOutcome, error) {
	return domain.UploadOutcome{}, nil
}

type boundarySessions struct {
	createErr error
	nextErr   error
}

func (sessions *boundarySessions) Create(context.Context, domain.Identity, domain.PullProjection, int) (domain.PullPage, error) {
	return domain.PullPage{}, sessions.createErr
}

func (sessions *boundarySessions) Next(context.Context, domain.Identity, string, int) (domain.PullPage, error) {
	return domain.PullPage{}, sessions.nextErr
}
