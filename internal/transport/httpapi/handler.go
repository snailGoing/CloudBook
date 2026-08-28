package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/observability"
	shelfsync "github.com/snailGoing/CloudBook/internal/sync"
)

const maxRequestBody = 1 << 20

type syncService interface {
	Pull(context.Context, domain.Identity, shelfsync.PullRequest) (domain.PullPage, error)
	Upload(context.Context, domain.Identity, domain.UploadRequest) (domain.UploadOutcome, error)
}

// HandlerOption configures request-boundary dependencies.
type HandlerOption func(*handler)

// WithLogger supplies the structured request logger.
func WithLogger(logger *slog.Logger) HandlerOption {
	return func(handler *handler) {
		if logger != nil {
			handler.logger = logger
		}
	}
}

// NewHandler returns the standard-library HTTP API router.
func NewHandler(service syncService, identityProvider IdentityProvider, metrics *observability.Metrics, options ...HandlerOption) http.Handler {
	if identityProvider == nil {
		identityProvider = NewIdentityProvider(false)
	}
	if metrics == nil {
		metrics = observability.NewMetrics()
	}
	handler := &handler{service: service, identityProvider: identityProvider, metrics: metrics, logger: slog.Default()}
	for _, option := range options {
		if option != nil {
			option(handler)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/shelf/list", handler.pull)
	mux.HandleFunc("POST /api/v1/shelf/update", handler.upload)
	mux.HandleFunc("GET /health/live", handler.live)
	mux.HandleFunc("GET /health/ready", handler.ready)
	mux.Handle("GET /metrics", metrics.PrometheusHandler())
	mux.HandleFunc("GET /demo", handler.serveDemo)
	mux.HandleFunc("GET /demo/", handler.serveDemo)
	return handler.instrument(mux)
}

type handler struct {
	service          syncService
	identityProvider IdentityProvider
	metrics          *observability.Metrics
	logger           *slog.Logger
	demoUIEnabled    bool
}

type requestState struct {
	requestID string
	serverMS  int64
	route     string
	code      string
}

type stateKey struct{}

func (h *handler) instrument(next http.Handler) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		started := time.Now()
		state := &requestState{requestID: requestID(request), serverMS: started.UnixMilli(), route: routeName(request), code: "OK"}
		writer := &statusWriter{ResponseWriter: response, status: http.StatusOK}
		request = request.WithContext(context.WithValue(request.Context(), stateKey{}, state))
		allowedMethod, knownRoute := routeMethod(request.URL.Path)
		switch {
		case !knownRoute:
			h.writeErrorCode(writer, request, http.StatusNotFound, "NOT_FOUND")
		case request.Method != allowedMethod:
			writer.Header().Set("Allow", allowedMethod)
			h.writeErrorCode(writer, request, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED")
		default:
			next.ServeHTTP(writer, request)
		}
		h.metrics.ObserveHTTP(state.route, request.Method, strconv.Itoa(writer.status), state.code, time.Since(started).Seconds())
		h.logger.Info("bookshelf request complete", "request_id", state.requestID, "route", state.route, "status", writer.status, "code", state.code)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (writer *statusWriter) WriteHeader(status int) {
	writer.status = status
	writer.ResponseWriter.WriteHeader(status)
}

func (h *handler) pull(response http.ResponseWriter, request *http.Request) {
	identity, err := h.identityProvider.Identity(request)
	if err != nil {
		h.writeError(response, request, err)
		return
	}
	pullRequest, err := parsePullRequest(request)
	if err != nil {
		h.writeError(response, request, shelfsync.ErrInvalidPullRequest)
		return
	}
	page, err := h.service.Pull(request.Context(), identity, pullRequest)
	if err != nil {
		if source, categorized := shelfsync.StorageSource(err); categorized && source == shelfsync.Redis {
			h.metrics.ObserveRedisError()
		}
		h.writeError(response, request, err)
		return
	}
	source := "mysql"
	if pullRequest.SyncID != "" {
		source = "redis"
	}
	h.metrics.ObservePull(string(page.Mode), source, page.SessionBytes)
	h.writeJSON(response, request, http.StatusOK, pullResponse{responseMeta: h.meta(request), Page: page.Page, Mode: page.Mode, SyncID: page.SyncID, Items: bookDTOs(page.Items), NextPage: page.NextPage, CacheVersion: decimalPointer(page.CacheVersion)})
}

func (h *handler) upload(response http.ResponseWriter, request *http.Request) {
	identity, err := h.identityProvider.Identity(request)
	if err != nil {
		h.writeError(response, request, err)
		return
	}
	body, err := decodeUploadBody(response, request)
	if err != nil {
		if errors.Is(err, errRequestTooLarge) {
			h.writeErrorCode(response, request, http.StatusRequestEntityTooLarge, "REQUEST_TOO_LARGE")
			return
		}
		h.writeError(response, request, err)
		return
	}
	if body.DeviceID == "" || !isCanonicalUUID(body.DeviceID) {
		h.writeError(response, request, domain.ErrInvalidDeviceID)
		return
	}
	if body.DeviceID != identity.DeviceID {
		h.writeError(response, request, domain.ErrSyncSessionForbidden)
		return
	}
	cacheVersion, err := requiredQueryUint64(request, "cache_ver")
	if err != nil {
		h.writeError(response, request, shelfsync.ErrInvalidPullRequest)
		return
	}
	if len(body.Items) == 0 {
		h.writeError(response, request, domain.ErrInvalidUpload)
		return
	}
	if len(body.Items) > 200 {
		h.writeErrorCode(response, request, http.StatusRequestEntityTooLarge, "BATCH_LIMIT_EXCEEDED")
		return
	}
	items, err := uploadItems(body.Items)
	if err != nil {
		h.writeError(response, request, err)
		return
	}
	requestBody := domain.UploadRequest{CacheVersion: cacheVersion, DeviceID: body.DeviceID, ClientNowMS: body.ClientNowMS, Items: items}
	outcome, err := h.service.Upload(request.Context(), identity, requestBody)
	if err != nil {
		h.observeUploadError(err)
		h.writeError(response, request, err)
		return
	}
	h.metrics.ObserveUpload(len(items), outcome.ChangedStates)
	h.writeJSON(response, request, http.StatusOK, uploadResponse{responseMeta: h.meta(request), CacheVersion: strconv.FormatUint(outcome.CacheVersion, 10), ItemResults: itemResultDTOs(outcome.Results)})
}

func (h *handler) observeUploadError(err error) {
	if errors.Is(err, domain.ErrCacheVersionStale) {
		h.metrics.ObserveVersionConflict()
	}
	if errors.Is(err, domain.ErrSyncBusy) {
		h.metrics.ObserveLockConflict()
	}
}

func (h *handler) live(response http.ResponseWriter, request *http.Request) {
	h.writeJSON(response, request, http.StatusOK, healthResponse{responseMeta: h.meta(request), Status: "ok"})
}

func (h *handler) ready(response http.ResponseWriter, request *http.Request) {
	if err := h.metrics.Ready(request.Context()); err != nil {
		h.writeErrorCode(response, request, http.StatusServiceUnavailable, "NOT_READY")
		return
	}
	h.writeJSON(response, request, http.StatusOK, healthResponse{responseMeta: h.meta(request), Status: "ok"})
}

func (h *handler) writeError(response http.ResponseWriter, request *http.Request, err error) {
	classified := classifyError(err)
	h.writeErrorCode(response, request, classified.status, classified.code)
}

func (h *handler) writeErrorCode(response http.ResponseWriter, request *http.Request, status int, code string) {
	state := requestStateFrom(request)
	state.code = code
	h.writeJSON(response, request, status, errorResponse{responseMeta: h.meta(request), Code: code})
}

func (h *handler) writeJSON(response http.ResponseWriter, request *http.Request, status int, body any) {
	response.Header().Set("Content-Type", "application/json; charset=utf-8")
	response.WriteHeader(status)
	if err := json.NewEncoder(response).Encode(body); err != nil {
		h.logger.Error("bookshelf response encode failed", "request_id", requestStateFrom(request).requestID, "route", routeName(request))
	}
}

func (h *handler) meta(request *http.Request) responseMeta {
	state := requestStateFrom(request)
	return responseMeta{RequestID: state.requestID, ServerTimeMS: state.serverMS}
}

func requestStateFrom(request *http.Request) *requestState {
	state, _ := request.Context().Value(stateKey{}).(*requestState)
	if state == nil {
		return &requestState{requestID: newUUID(), serverMS: time.Now().UnixMilli(), route: routeName(request), code: "INTERNAL"}
	}
	return state
}

func parsePullRequest(request *http.Request) (shelfsync.PullRequest, error) {
	query := request.URL.Query()
	if syncID, ok := query["sync_id"]; ok {
		if len(query) != 2 || len(syncID) != 1 || len(query["page"]) != 1 || !isSyncID(syncID[0]) {
			return shelfsync.PullRequest{}, errors.New("invalid next page parameters")
		}
		page, err := parsePositiveInt(query["page"][0], 0)
		if err != nil || page < 2 {
			return shelfsync.PullRequest{}, errors.New("invalid next page")
		}
		return shelfsync.PullRequest{SyncID: syncID[0], Page: page}, nil
	}
	if len(query) < 2 || len(query) > 3 || len(query["page"]) != 1 || len(query["limit"]) != 1 {
		return shelfsync.PullRequest{}, errors.New("invalid first page parameters")
	}
	for key, values := range query {
		if (key != "page" && key != "limit" && key != "cache_ver") || len(values) != 1 {
			return shelfsync.PullRequest{}, errors.New("invalid first page parameter")
		}
	}
	page, err := parsePositiveInt(query["page"][0], 0)
	if err != nil || page != 1 {
		return shelfsync.PullRequest{}, errors.New("invalid first page")
	}
	limit, err := parsePositiveInt(query["limit"][0], 200)
	if err != nil {
		return shelfsync.PullRequest{}, err
	}
	result := shelfsync.PullRequest{Page: page, Limit: limit}
	if cache, ok := query["cache_ver"]; ok {
		version, err := parseDecimalUint64(cache[0])
		if err != nil {
			return shelfsync.PullRequest{}, err
		}
		result.CacheVersion = &version
	}
	return result, nil
}

func requiredQueryUint64(request *http.Request, name string) (uint64, error) {
	query := request.URL.Query()
	if len(query) != 1 || len(query[name]) != 1 {
		return 0, errors.New("invalid query")
	}
	return parseDecimalUint64(query[name][0])
}

func parsePositiveInt(value string, maximum int) (int, error) {
	parsed, err := parseDecimalUint64(value)
	if err != nil || parsed == 0 || (maximum != 0 && parsed > uint64(maximum)) || parsed > uint64(^uint(0)>>1) {
		return 0, errors.New("invalid positive integer")
	}
	return int(parsed), nil
}

func isSyncID(value string) bool {
	if len(value) != 32 {
		return false
	}
	for _, character := range value {
		if !((character >= '0' && character <= '9') || (character >= 'a' && character <= 'f')) {
			return false
		}
	}
	return true
}

var errRequestTooLarge = errors.New("request body too large")

func decodeUploadBody(response http.ResponseWriter, request *http.Request) (uploadBody, error) {
	if request.ContentLength > maxRequestBody {
		return uploadBody{}, errRequestTooLarge
	}
	request.Body = http.MaxBytesReader(response, request.Body, maxRequestBody)
	raw, err := io.ReadAll(request.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return uploadBody{}, errRequestTooLarge
		}
		return uploadBody{}, fmt.Errorf("%w: request body", domain.ErrInvalidUpload)
	}
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	var body uploadBody
	if err := decoder.Decode(&body); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return uploadBody{}, errRequestTooLarge
		}
		return uploadBody{}, fmt.Errorf("%w: JSON body", domain.ErrInvalidUpload)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return uploadBody{}, fmt.Errorf("%w: trailing JSON", domain.ErrInvalidUpload)
	}
	return body, nil
}

func uploadItems(source []uploadItemBody) ([]domain.UploadItem, error) {
	items := make([]domain.UploadItem, len(source))
	for index, item := range source {
		bookID, err := parseDecimalUint64(item.BookID)
		if err != nil {
			return nil, domain.ErrInvalidUpload
		}
		chapterID, err := optionalDecimalUint64(item.ChapterID)
		if err != nil {
			return nil, domain.ErrInvalidUpload
		}
		contentVersion, err := optionalDecimalUint64(item.ContentVersion)
		if err != nil {
			return nil, domain.ErrInvalidUpload
		}
		if item.ChapterOrder > uint64(^uint32(0)) || item.AnchorOffset > uint64(^uint32(0)) || item.PercentBP > uint64(^uint16(0)) {
			return nil, domain.ErrInvalidUpload
		}
		items[index] = domain.UploadItem{OpID: item.OpID, BookID: bookID, Type: domain.OperationType(item.Type), ChangedAtMS: item.ChangedAtMS, BookName: item.BookName, Author: item.Author, CoverURI: item.CoverURI, ChapterID: chapterID, ChapterOrder: uint32(item.ChapterOrder), ContentVersion: contentVersion, AnchorID: item.AnchorID, AnchorOffset: uint32(item.AnchorOffset), PercentBP: uint16(item.PercentBP)}
	}
	return items, nil
}

func optionalDecimalUint64(value string) (uint64, error) {
	if value == "" {
		return 0, nil
	}
	return parseDecimalUint64(value)
}

func routeName(request *http.Request) string {
	if request.URL.Path == "/demo" || strings.HasPrefix(request.URL.Path, "/demo/") {
		return "demo"
	}
	switch request.URL.Path {
	case "/api/v1/shelf/list":
		return "shelf_list"
	case "/api/v1/shelf/update":
		return "shelf_update"
	case "/health/live":
		return "health_live"
	case "/health/ready":
		return "health_ready"
	case "/metrics":
		return "metrics"
	default:
		return "not_found"
	}
}

func routeMethod(path string) (string, bool) {
	if path == "/demo" || strings.HasPrefix(path, "/demo/") {
		return http.MethodGet, true
	}
	switch path {
	case "/api/v1/shelf/list", "/health/live", "/health/ready", "/metrics":
		return http.MethodGet, true
	case "/api/v1/shelf/update":
		return http.MethodPost, true
	default:
		return "", false
	}
}

func requestID(request *http.Request) string {
	if value := request.Header.Get("X-Request-ID"); isCanonicalUUID(value) {
		return value
	}
	return newUUID()
}

func newUUID() string {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	value[6] = (value[6] & 0x0f) | 0x40
	value[8] = (value[8] & 0x3f) | 0x80
	encoded := hex.EncodeToString(value[:])
	return strings.Join([]string{encoded[0:8], encoded[8:12], encoded[12:16], encoded[16:20], encoded[20:32]}, "-")
}

type responseMeta struct {
	RequestID    string `json:"request_id"`
	ServerTimeMS int64  `json:"server_time_ms"`
}

type errorResponse struct {
	responseMeta
	Code string `json:"code"`
}

type healthResponse struct {
	responseMeta
	Status string `json:"status"`
}

type pullResponse struct {
	responseMeta
	Page         int             `json:"page"`
	Mode         domain.SyncMode `json:"mode"`
	SyncID       string          `json:"sync_id,omitempty"`
	Items        []bookDTO       `json:"items"`
	NextPage     *int            `json:"next_page"`
	CacheVersion *string         `json:"cache_ver,omitempty"`
}

type uploadResponse struct {
	responseMeta
	CacheVersion string          `json:"cache_ver"`
	ItemResults  []itemResultDTO `json:"item_results"`
}

type bookDTO struct {
	BookID            string `json:"book_id"`
	BookName          string `json:"book_name"`
	Author            string `json:"author"`
	CoverURI          string `json:"cover_uri"`
	OnShelf           bool   `json:"on_shelf"`
	AddedAtMS         int64  `json:"added_at_ms"`
	RemovedAtMS       int64  `json:"removed_at_ms"`
	LastReadAtMS      int64  `json:"last_read_at_ms"`
	HasProgress       bool   `json:"has_progress"`
	ChapterID         string `json:"chapter_id"`
	ChapterOrder      uint32 `json:"chapter_order"`
	ContentVersion    string `json:"content_version"`
	AnchorID          string `json:"anchor_id"`
	AnchorOffset      uint32 `json:"anchor_offset"`
	PercentBP         uint16 `json:"percent_bp"`
	LastOpType        string `json:"last_op_type"`
	LastChangedAtMS   int64  `json:"last_changed_at_ms"`
	LastDeviceID      string `json:"last_device_id"`
	LastChangeVersion string `json:"last_change_ver"`
}

func bookDTOs(states []domain.BookState) []bookDTO {
	result := make([]bookDTO, len(states))
	for index, state := range states {
		result[index] = bookDTO{BookID: strconv.FormatUint(state.BookID, 10), BookName: state.BookName, Author: state.Author, CoverURI: state.CoverURI, OnShelf: state.OnShelf, AddedAtMS: state.AddedAtMS, RemovedAtMS: state.RemovedAtMS, LastReadAtMS: state.LastReadAtMS, HasProgress: state.HasProgress, ChapterID: strconv.FormatUint(state.ChapterID, 10), ChapterOrder: state.ChapterOrder, ContentVersion: strconv.FormatUint(state.ContentVersion, 10), AnchorID: state.AnchorID, AnchorOffset: state.AnchorOffset, PercentBP: state.PercentBP, LastOpType: string(state.LastOpType), LastChangedAtMS: state.LastChangedAtMS, LastDeviceID: state.LastDeviceID, LastChangeVersion: strconv.FormatUint(state.LastChangeVersion, 10)}
	}
	return result
}

type itemResultDTO struct {
	OpID   string `json:"op_id"`
	Status string `json:"status"`
}

func itemResultDTOs(results []domain.ItemResult) []itemResultDTO {
	result := make([]itemResultDTO, len(results))
	for index, item := range results {
		result[index] = itemResultDTO{OpID: item.OpID, Status: string(item.Status)}
	}
	return result
}

func decimalPointer(value *uint64) *string {
	if value == nil {
		return nil
	}
	result := strconv.FormatUint(*value, 10)
	return &result
}

type uploadBody struct {
	DeviceID    string           `json:"device_id"`
	ClientNowMS int64            `json:"client_now_ms"`
	Items       []uploadItemBody `json:"items"`
}

type uploadItemBody struct {
	OpID           string `json:"op_id"`
	BookID         string `json:"book_id"`
	Type           string `json:"type"`
	ChangedAtMS    int64  `json:"changed_at_ms"`
	BookName       string `json:"book_name"`
	Author         string `json:"author"`
	CoverURI       string `json:"cover_uri"`
	ChapterID      string `json:"chapter_id"`
	ChapterOrder   uint64 `json:"chapter_order"`
	ContentVersion string `json:"content_version"`
	AnchorID       string `json:"anchor_id"`
	AnchorOffset   uint64 `json:"anchor_offset"`
	PercentBP      uint64 `json:"percent_bp"`
}
