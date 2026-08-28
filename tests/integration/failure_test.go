//go:build integration

package integration_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/observability"
	"github.com/snailGoing/CloudBook/internal/routing"
	redisstore "github.com/snailGoing/CloudBook/internal/session/redis"
	mysqlstore "github.com/snailGoing/CloudBook/internal/storage/mysql"
	shelfsync "github.com/snailGoing/CloudBook/internal/sync"
	"github.com/snailGoing/CloudBook/internal/transport/httpapi"
)

func TestRedisPauseInterruptsOnlyPaginationAndMySQLTruthSurvives(t *testing.T) {
	client := newAPIClient(t)
	status, seeded := client.upload(0, addOperation(7001), addOperation(7002), addOperation(7003))
	assertStatus(t, status, http.StatusOK, seeded)
	status, first := client.pull(nil, 1)
	assertStatus(t, status, http.StatusOK, first)
	assertNoEarlyVersion(t, first)

	resume := pauseComposeService(t, "redis")
	status, unavailable := client.next(first.SyncID, 2)
	assertStatus(t, status, http.StatusServiceUnavailable, unavailable)
	if unavailable.Code != "TEMPORARY_UNAVAILABLE" {
		t.Fatalf("Redis pause code = %q, want TEMPORARY_UNAVAILABLE", unavailable.Code)
	}
	route := testRoute(t, client.userID)
	var version uint64
	if err := route.Writer.QueryRow(`SELECT current_cache_ver FROM user_sync_clock WHERE slot_id=? AND user_id=?`, route.SlotID, client.userID).Scan(&version); err != nil {
		t.Fatalf("read MySQL version during Redis pause: %v", err)
	}
	if version != 1 {
		t.Fatalf("MySQL version during Redis pause = %d, want unchanged 1", version)
	}
	resume()

	zero := uint64(0)
	status, restarted := client.pull(&zero, 200)
	assertStatus(t, status, http.StatusOK, restarted)
	assertVersion(t, restarted, 1)
	if len(restarted.Items) != 3 {
		t.Fatalf("restart from original version returned %d items, want 3", len(restarted.Items))
	}
}

func TestKafkaPauseDoesNotFailUploadAndCommittedEventPublishesAfterResume(t *testing.T) {
	client := newAPIClient(t)
	consumer := newKafkaConsumer(t, relayTopics...)
	resume := pauseComposeService(t, "kafka")

	status, uploaded := client.upload(0, addOperation(7101))
	assertStatus(t, status, http.StatusOK, uploaded)
	assertApplied(t, uploaded, 1)
	route := testRoute(t, client.userID)
	assertDurableCounts(t, route, client.userID, 1, 1, 1)
	resume()

	records := consumeMatchingUser(t, consumer, client.userID, relayTopics, 45*time.Second)
	for _, record := range records {
		assertRedactedPayload(t, record.Value, 1, 7101)
	}
}

func TestRelayRestartRecoversExpiredProcessingLease(t *testing.T) {
	stopComposeService(t, "relay")
	started := false
	t.Cleanup(func() {
		if !started {
			_ = runCompose("start", "relay")
		}
	})

	userID := uniqueUserID()
	cleanupUser(t, userID)
	route := testRoute(t, userID)
	eventID := uuidBytes(t, uniqueUUID())
	deviceID := uuidBytes(t, testDeviceID)
	payload := `{"cache_version":"1","changes":[{"book_id":"7201","type":"ADD"}]}`
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := route.Writer.ExecContext(ctx, `INSERT INTO `+route.OutboxTable+`
		(event_id,slot_id,user_id,cache_ver,trace_id,source_device_id,payload,status,retry_count,available_at,created_at)
		VALUES (?,?,?,?,?,?,?,?,?,UTC_TIMESTAMP(3)-INTERVAL 1 MINUTE,UTC_TIMESTAMP(3)-INTERVAL 2 MINUTE)`,
		eventID, route.SlotID, userID, 1, eventID, deviceID, payload, 1, 1)
	if err != nil {
		t.Fatalf("insert expired PROCESSING event: %v", err)
	}
	consumer := newKafkaConsumer(t, relayTopics...)
	if err := runCompose("start", "relay"); err != nil {
		t.Fatalf("restart relay: %v", err)
	}
	started = true

	records := consumeMatchingUser(t, consumer, userID, relayTopics, 30*time.Second)
	if len(records) != 2 {
		t.Fatalf("recovered Kafka records = %d, want 2", len(records))
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		var status uint8
		err := route.Writer.QueryRowContext(context.Background(), `SELECT status FROM `+route.OutboxTable+` WHERE event_id=?`, eventID).Scan(&status)
		if err == nil && status == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expired lease did not recover to SENT, last status=%d error=%v", status, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestHTTPReturnsCommitUnknown503WithoutProductionFaultHook(t *testing.T) {
	userID := uniqueUserID()
	cleanupUser(t, userID)
	router := testRouter(t)
	repository := &commitUnknownRepository{delegate: mysqlstore.NewRepository()}
	redis := openTestRedis(t)
	service := shelfsync.NewService(router, repository, redisstore.New(redis))
	handler := httpapi.NewHandler(service, httpapi.NewIdentityProvider(true), observability.NewMetrics())
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client := &apiClient{t: t, baseURL: server.URL, userID: userID, device: testDeviceID, http: server.Client()}

	status, response := client.upload(0, addOperation(7301))
	assertStatus(t, status, http.StatusServiceUnavailable, response)
	if response.Code != "COMMIT_UNKNOWN" {
		t.Fatalf("commit-unknown code = %q, want COMMIT_UNKNOWN", response.Code)
	}
}

type commitUnknownRepository struct {
	delegate shelfsync.Repository
}

func (repository *commitUnknownRepository) EnsureAccount(ctx context.Context, route routing.Route, userID uint64) error {
	return repository.delegate.EnsureAccount(ctx, route, userID)
}

func (repository *commitUnknownRepository) LoadPull(ctx context.Context, route routing.Route, userID uint64, version *uint64) (domain.PullProjection, error) {
	return repository.delegate.LoadPull(ctx, route, userID, version)
}

func (repository *commitUnknownRepository) Upload(context.Context, routing.Route, uint64, domain.NormalizedUpload) (domain.UploadOutcome, error) {
	return domain.UploadOutcome{}, domain.ErrCommitUnknown
}

type composeResume struct {
	t           *testing.T
	service     string
	mu          sync.Mutex
	restored    bool
	inspect     func(string) (composeServiceState, error)
	unpause     func(string) error
	waitHealthy func(string, time.Duration) error
}

type composeServiceState struct {
	Health string `json:"Health"`
	State  string `json:"State"`
}

func pauseComposeService(t *testing.T, service string) func() {
	t.Helper()
	if err := runCompose("pause", service); err != nil {
		t.Fatalf("pause Compose service %s: %v", service, err)
	}
	resume := &composeResume{
		t:       t,
		service: service,
		inspect: inspectComposeService,
		unpause: func(service string) error {
			return runCompose("unpause", service)
		},
		waitHealthy: waitComposeServiceHealthy,
	}
	t.Cleanup(resume.cleanup)
	return resume.must
}

func (resume *composeResume) must() {
	resume.t.Helper()
	if err := resume.restore(); err != nil {
		resume.t.Fatalf("restore Compose service %s: %v", resume.service, err)
	}
}

func (resume *composeResume) cleanup() {
	resume.t.Helper()
	if err := resume.restore(); err != nil {
		resume.t.Errorf("cleanup restore Compose service %s: %v", resume.service, err)
	}
}

func (resume *composeResume) restore() error {
	resume.mu.Lock()
	defer resume.mu.Unlock()
	if resume.restored {
		return nil
	}
	state, err := resume.inspect(resume.service)
	if err != nil {
		return fmt.Errorf("inspect state: %w", err)
	}
	if state.State == "running" && state.Health == "healthy" {
		resume.restored = true
		return nil
	}
	switch state.State {
	case "paused":
		if err := resume.unpause(resume.service); err != nil {
			return fmt.Errorf("unpause: %w", err)
		}
	case "running":
		// A prior attempt may have unpaused the service before its health wait failed.
	default:
		return fmt.Errorf("unexpected state=%s health=%s", state.State, state.Health)
	}
	if err := resume.waitHealthy(resume.service, 20*time.Second); err != nil {
		return fmt.Errorf("wait for health: %w", err)
	}
	resume.restored = true
	return nil
}

func waitComposeServiceHealthy(service string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastState string
	for {
		state, err := inspectComposeService(service)
		if err == nil {
			lastState = fmt.Sprintf("state=%s health=%s", state.State, state.Health)
			if state.State == "running" && state.Health == "healthy" {
				return nil
			}
		} else {
			lastState = err.Error()
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out after %s (last %s)", timeout, lastState)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func inspectComposeService(service string) (composeServiceState, error) {
	command := exec.Command("docker", "compose", "-f", "deploy/compose.yaml", "ps", "--format", "json", service)
	command.Dir = repositoryRoot()
	output, err := command.CombinedOutput()
	if err != nil {
		return composeServiceState{}, errors.New(strings.TrimSpace(string(output)) + ": " + err.Error())
	}
	var state composeServiceState
	if err := json.Unmarshal(output, &state); err != nil {
		return composeServiceState{}, fmt.Errorf("decode Compose state %q: %w", strings.TrimSpace(string(output)), err)
	}
	return state, nil
}

func stopComposeService(t *testing.T, service string) {
	t.Helper()
	if err := runCompose("stop", service); err != nil {
		t.Fatalf("stop Compose service %s: %v", service, err)
	}
}

func runCompose(arguments ...string) error {
	args := append([]string{"compose", "-f", "deploy/compose.yaml"}, arguments...)
	command := exec.Command("docker", args...)
	command.Dir = repositoryRoot()
	output, err := command.CombinedOutput()
	if err != nil {
		return errors.New(strings.TrimSpace(string(output)) + ": " + err.Error())
	}
	return nil
}

func repositoryRoot() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

func uuidBytes(t *testing.T, value string) []byte {
	t.Helper()
	decoded, err := hex.DecodeString(strings.ReplaceAll(value, "-", ""))
	if err != nil || len(decoded) != 16 {
		t.Fatalf("decode UUID %q: %v", value, err)
	}
	return decoded
}
