package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/observability"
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
		{name: "out of order", err: domain.ErrPageOutOfOrder, status: http.StatusConflict, code: "PAGE_OUT_OF_ORDER"},
		{name: "expired", err: domain.ErrSyncSessionExpired, status: http.StatusGone, code: "SYNC_SESSION_EXPIRED"},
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

	service := &fakeService{upload: domain.UploadOutcome{CacheVersion: 9, Results: []domain.ItemResult{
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

func TestPullSessionFailureRecordsRedisErrorMetric(t *testing.T) {
	t.Parallel()
	metrics := observability.NewMetrics()
	handler := httpapi.NewHandler(&fakeService{pullErr: errors.New("redis unavailable")}, httpapi.NewTrustedHeaderIdentityProvider(), metrics)
	syncID := "00112233445566778899aabbccddeeff"
	assertError(t, serve(handler, authenticatedRequest(http.MethodGet, "/api/v1/shelf/list?sync_id="+syncID+"&page=2", nil)), http.StatusInternalServerError, "INTERNAL")
	metricsResponse := serve(handler, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(metricsResponse.Body.String(), "bookshelf_pull_redis_errors_total 1") {
		t.Fatalf("GET metrics = %q, want one Redis session error", metricsResponse.Body.String())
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
