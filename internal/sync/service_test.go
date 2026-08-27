package sync_test

import (
	"context"
	"database/sql/driver"
	"errors"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/routing"
	shelfsync "github.com/snailGoing/CloudBook/internal/sync"
)

var (
	serviceIdentity = domain.Identity{UserID: 42, DeviceID: "00112233-4455-4677-8899-aabbccddeeff"}
	serviceRoute    = routing.Route{ClusterID: "1", SlotID: 12, StateTable: "user_book_state_012", OutboxTable: "outbox_event_01"}
)

func TestPullSinglePageEnsuresAccountAndReturnsTargetVersion(t *testing.T) {
	t.Parallel()
	repository := &fakeRepository{projection: projection(2, 17)}
	router := &fakeRouter{route: serviceRoute}
	sessions := &fakeSessions{}
	service := shelfsync.NewService(router, repository, sessions)

	got, err := service.Pull(context.Background(), serviceIdentity, shelfsync.PullRequest{Page: 1, Limit: 2})
	if err != nil {
		t.Fatalf("Pull() error = %v", err)
	}
	if got.Page != 1 || got.Mode != domain.SyncFull || len(got.Items) != 2 || got.NextPage != nil || got.CacheVersion == nil || *got.CacheVersion != 17 {
		t.Fatalf("Pull() = %#v, want one full page at cache version 17", got)
	}
	if sessions.createCalled {
		t.Fatal("Pull() created a Redis session for a result that fits one page")
	}
	wantCalls := []string{"route", "ensure", "load"}
	if !reflect.DeepEqual(repository.calls, wantCalls[1:]) || !reflect.DeepEqual(router.calls, wantCalls[:1]) {
		t.Fatalf("Pull() calls router=%v repository=%v, want route then ensure then load", router.calls, repository.calls)
	}
	if repository.ensureUser != 42 || repository.loadUser != 42 || repository.loadVersion != nil {
		t.Fatalf("Pull() repository inputs = ensure user %d load user %d version %v, want user 42 and no client version", repository.ensureUser, repository.loadUser, repository.loadVersion)
	}
}

func TestPullMultiPageDoesNotExposeVersionOnFirstPage(t *testing.T) {
	t.Parallel()
	repository := &fakeRepository{projection: projection(201, 12)}
	sessions := &fakeSessions{created: domain.PullPage{SyncID: "aabb", Page: 1, Mode: domain.SyncFull, Items: []domain.BookState{{BookID: 1}}, NextPage: intPointer(2)}}
	service := shelfsync.NewService(&fakeRouter{route: serviceRoute}, repository, sessions)

	got, err := service.Pull(context.Background(), serviceIdentity, shelfsync.PullRequest{Page: 1, Limit: 200})
	if err != nil {
		t.Fatalf("Pull() error = %v", err)
	}
	if got.CacheVersion != nil || got.NextPage == nil || *got.NextPage != 2 {
		t.Fatalf("Pull() = %#v, want first page without cache version and next page 2", got)
	}
	if !sessions.createCalled || sessions.createLimit != 200 || len(sessions.createProjection.States) != 201 {
		t.Fatalf("Pull() session input = called %t limit %d states %d, want projection split at 200", sessions.createCalled, sessions.createLimit, len(sessions.createProjection.States))
	}
}

func TestPullNextPageUsesOnlyBoundSession(t *testing.T) {
	t.Parallel()
	repository := &fakeRepository{}
	router := &fakeRouter{route: serviceRoute}
	sessions := &fakeSessions{next: domain.PullPage{SyncID: "aabb", Page: 2, Mode: domain.SyncFull, CacheVersion: uint64Pointer(12)}}
	service := shelfsync.NewService(router, repository, sessions)

	got, err := service.Pull(context.Background(), serviceIdentity, shelfsync.PullRequest{SyncID: "aabb", Page: 2})
	if err != nil {
		t.Fatalf("Pull() error = %v", err)
	}
	if got.Page != 2 || got.CacheVersion == nil || *got.CacheVersion != 12 {
		t.Fatalf("Pull() = %#v, want final session page at version 12", got)
	}
	if len(router.calls) != 0 || len(repository.calls) != 0 {
		t.Fatalf("Pull(next page) routed or read MySQL: router=%v repository=%v", router.calls, repository.calls)
	}
	if !sessions.nextCalled || sessions.nextIdentity != serviceIdentity || sessions.nextSyncID != "aabb" || sessions.nextPage != 2 {
		t.Fatalf("Pull(next page) session input = %#v, want identity-bound page 2", sessions)
	}
}

func TestUploadNormalizesAtReceivedTimeBeforeRoutedWrite(t *testing.T) {
	t.Parallel()
	receivedAt := time.UnixMilli(7_000)
	repository := &fakeRepository{uploadResult: domain.UploadOutcome{CacheVersion: 9, Results: []domain.ItemResult{{OriginalIndex: 0, OpID: "00112233-4455-4677-8899-aabbccddeeff", Status: domain.AppliedClientWins}}}}
	router := &fakeRouter{route: serviceRoute}
	service := shelfsync.NewService(router, repository, &fakeSessions{}, shelfsync.WithClock(func() time.Time { return receivedAt }))
	request := domain.UploadRequest{
		CacheVersion: 8, DeviceID: serviceIdentity.DeviceID, ClientNowMS: 6_000,
		Items: []domain.UploadItem{{OpID: "00112233-4455-4677-8899-aabbccddeeff", BookID: 7, Type: domain.Remove, ChangedAtMS: 5_000}},
	}

	got, err := service.Upload(context.Background(), serviceIdentity, request)
	if err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	if got.CacheVersion != 9 || len(got.Results) != 1 || got.Results[0].Status != domain.AppliedClientWins {
		t.Fatalf("Upload() = %#v, want committed result at version 9", got)
	}
	if !reflect.DeepEqual(repository.calls, []string{"ensure", "upload"}) || !reflect.DeepEqual(router.calls, []string{"route"}) {
		t.Fatalf("Upload() calls router=%v repository=%v, want route then ensure then upload", router.calls, repository.calls)
	}
	if repository.uploadRoute != serviceRoute || repository.uploadUser != serviceIdentity.UserID || repository.upload.ReceivedAtMS != 7_000 || repository.upload.Items[0].EffectiveChangedAtMS != 6_000 {
		t.Fatalf("Upload() repository input = %#v, want route/user and normalized timestamp 6000 at receive time 7000", repository)
	}
}

func TestUploadEnsuresAccountBeforeRoutedWrite(t *testing.T) {
	t.Parallel()
	repository := &fakeRepository{uploadResult: domain.UploadOutcome{CacheVersion: 1}}
	service := shelfsync.NewService(&fakeRouter{route: serviceRoute}, repository, &fakeSessions{}, shelfsync.WithClock(func() time.Time { return time.UnixMilli(7_000) }))
	request := domain.UploadRequest{CacheVersion: 0, DeviceID: serviceIdentity.DeviceID, ClientNowMS: 6_000, Items: []domain.UploadItem{{OpID: "00112233-4455-4677-8899-aabbccddeeff", BookID: 7, Type: domain.Remove, ChangedAtMS: 5_000}}}

	if _, err := service.Upload(context.Background(), serviceIdentity, request); err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	if !reflect.DeepEqual(repository.calls, []string{"ensure", "upload"}) || repository.ensureUser != serviceIdentity.UserID {
		t.Fatalf("Upload() repository calls = %v for user %d, want account initialization before write for user %d", repository.calls, repository.ensureUser, serviceIdentity.UserID)
	}
}

func TestPullRejectsMalformedFirstAndNextPageRequests(t *testing.T) {
	t.Parallel()
	service := shelfsync.NewService(&fakeRouter{route: serviceRoute}, &fakeRepository{}, &fakeSessions{})
	for _, request := range []shelfsync.PullRequest{
		{Page: 1, Limit: 0},
		{Page: 2, Limit: 1},
		{SyncID: "aabb", Page: 2, Limit: 1},
		{SyncID: "aabb", Page: 1},
	} {
		if _, err := service.Pull(context.Background(), serviceIdentity, request); !errors.Is(err, shelfsync.ErrInvalidPullRequest) {
			t.Fatalf("Pull(%#v) error = %v, want ErrInvalidPullRequest", request, err)
		}
	}
}

func TestServiceClassifiesOnlyInfrastructureFailuresByStorageBoundary(t *testing.T) {
	t.Parallel()
	mysqlFailure := errors.New("writer connection reset")
	redisFailure := errors.New("session store unavailable")
	for _, test := range []struct {
		name    string
		service *shelfsync.Service
		request shelfsync.PullRequest
		want    shelfsync.InfrastructureSource
		cause   error
	}{
		{
			name:    "mysql pull",
			service: shelfsync.NewService(&fakeRouter{route: serviceRoute}, &fakeRepository{loadErr: mysqlFailure}, &fakeSessions{}),
			request: shelfsync.PullRequest{Page: 1, Limit: 1},
			want:    shelfsync.MySQL,
			cause:   mysqlFailure,
		},
		{
			name:    "redis session creation",
			service: shelfsync.NewService(&fakeRouter{route: serviceRoute}, &fakeRepository{projection: projection(2, 1)}, &fakeSessions{createErr: redisFailure}),
			request: shelfsync.PullRequest{Page: 1, Limit: 1},
			want:    shelfsync.Redis,
			cause:   redisFailure,
		},
		{
			name:    "redis next page",
			service: shelfsync.NewService(&fakeRouter{route: serviceRoute}, &fakeRepository{}, &fakeSessions{nextErr: redisFailure}),
			request: shelfsync.PullRequest{SyncID: "aabb", Page: 2},
			want:    shelfsync.Redis,
			cause:   redisFailure,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := test.service.Pull(context.Background(), serviceIdentity, test.request)
			if !errors.Is(err, test.cause) {
				t.Fatalf("Pull() error = %v, want wrapped cause %v", err, test.cause)
			}
			if got, ok := shelfsync.StorageSource(err); !ok || got != test.want {
				t.Fatalf("Pull() storage source = %q, %t, want %q, true", got, ok, test.want)
			}
		})
	}

	service := shelfsync.NewService(&fakeRouter{route: serviceRoute}, &fakeRepository{}, &fakeSessions{nextErr: domain.ErrSyncSessionExpired})
	_, err := service.Pull(context.Background(), serviceIdentity, shelfsync.PullRequest{SyncID: "aabb", Page: 2})
	if !errors.Is(err, domain.ErrSyncSessionExpired) {
		t.Fatalf("Pull() error = %v, want stable expired-session error", err)
	}
	if source, ok := shelfsync.StorageSource(err); ok {
		t.Fatalf("Pull() storage source = %q, want no infrastructure category for a domain error", source)
	}
}

func TestServiceSeparatesStorageSourceFromRetryability(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name       string
		service    *shelfsync.Service
		request    shelfsync.PullRequest
		wantSource shelfsync.InfrastructureSource
		retryable  bool
	}{
		{
			name:       "temporary mysql driver failure",
			service:    shelfsync.NewService(&fakeRouter{route: serviceRoute}, &fakeRepository{loadErr: driver.ErrBadConn}, &fakeSessions{}),
			request:    shelfsync.PullRequest{Page: 1, Limit: 1},
			wantSource: shelfsync.MySQL,
			retryable:  true,
		},
		{
			name:       "permanent mysql failure",
			service:    shelfsync.NewService(&fakeRouter{route: serviceRoute}, &fakeRepository{loadErr: errors.New("invalid generated table")}, &fakeSessions{}),
			request:    shelfsync.PullRequest{Page: 1, Limit: 1},
			wantSource: shelfsync.MySQL,
			retryable:  false,
		},
		{
			name:       "temporary redis timeout",
			service:    shelfsync.NewService(&fakeRouter{route: serviceRoute}, &fakeRepository{}, &fakeSessions{nextErr: &net.DNSError{IsTimeout: true}}),
			request:    shelfsync.PullRequest{SyncID: "aabb", Page: 2},
			wantSource: shelfsync.Redis,
			retryable:  true,
		},
		{
			name:       "permanent redis failure",
			service:    shelfsync.NewService(&fakeRouter{route: serviceRoute}, &fakeRepository{}, &fakeSessions{nextErr: errors.New("corrupt page codec")}),
			request:    shelfsync.PullRequest{SyncID: "aabb", Page: 2},
			wantSource: shelfsync.Redis,
			retryable:  false,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := test.service.Pull(context.Background(), serviceIdentity, test.request)
			if source, ok := shelfsync.StorageSource(err); !ok || source != test.wantSource {
				t.Fatalf("Pull() storage source = %q, %t, want %q, true", source, ok, test.wantSource)
			}
			if got := shelfsync.StorageRetryable(err); got != test.retryable {
				t.Fatalf("Pull() retryable = %t, want %t", got, test.retryable)
			}
		})
	}
}

type fakeRouter struct {
	route routing.Route
	calls []string
}

func (r *fakeRouter) Route(uint64) routing.Route {
	r.calls = append(r.calls, "route")
	return r.route
}

type fakeRepository struct {
	projection   domain.PullProjection
	uploadResult domain.UploadOutcome
	err          error
	ensureErr    error
	loadErr      error
	uploadErr    error
	calls        []string
	ensureUser   uint64
	loadUser     uint64
	loadVersion  *uint64
	uploadRoute  routing.Route
	uploadUser   uint64
	upload       domain.NormalizedUpload
}

func (r *fakeRepository) EnsureAccount(_ context.Context, _ routing.Route, userID uint64) error {
	r.calls = append(r.calls, "ensure")
	r.ensureUser = userID
	if r.ensureErr != nil {
		return r.ensureErr
	}
	return r.err
}

func (r *fakeRepository) LoadPull(_ context.Context, _ routing.Route, userID uint64, version *uint64) (domain.PullProjection, error) {
	r.calls = append(r.calls, "load")
	r.loadUser = userID
	r.loadVersion = version
	if r.loadErr != nil {
		return r.projection, r.loadErr
	}
	return r.projection, r.err
}

func (r *fakeRepository) Upload(_ context.Context, route routing.Route, userID uint64, upload domain.NormalizedUpload) (domain.UploadOutcome, error) {
	r.calls = append(r.calls, "upload")
	r.uploadRoute = route
	r.uploadUser = userID
	r.upload = upload
	if r.uploadErr != nil {
		return r.uploadResult, r.uploadErr
	}
	return r.uploadResult, r.err
}

type fakeSessions struct {
	created          domain.PullPage
	next             domain.PullPage
	err              error
	createErr        error
	nextErr          error
	createCalled     bool
	createProjection domain.PullProjection
	createLimit      int
	nextCalled       bool
	nextIdentity     domain.Identity
	nextSyncID       string
	nextPage         int
}

func (s *fakeSessions) Create(_ context.Context, _ domain.Identity, projection domain.PullProjection, limit int) (domain.PullPage, error) {
	s.createCalled = true
	s.createProjection = projection
	s.createLimit = limit
	if s.createErr != nil {
		return s.created, s.createErr
	}
	return s.created, s.err
}

func (s *fakeSessions) Next(_ context.Context, identity domain.Identity, syncID string, page int) (domain.PullPage, error) {
	s.nextCalled = true
	s.nextIdentity = identity
	s.nextSyncID = syncID
	s.nextPage = page
	if s.nextErr != nil {
		return s.next, s.nextErr
	}
	return s.next, s.err
}

func projection(count int, version uint64) domain.PullProjection {
	states := make([]domain.BookState, count)
	for index := range states {
		states[index] = domain.BookState{BookID: uint64(index + 1)}
	}
	return domain.PullProjection{Mode: domain.SyncFull, TargetVersion: version, States: states}
}

func intPointer(value int) *int          { return &value }
func uint64Pointer(value uint64) *uint64 { return &value }
