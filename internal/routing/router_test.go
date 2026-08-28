package routing_test

import (
	"database/sql"
	"fmt"
	"regexp"
	"testing"

	"github.com/snailGoing/CloudBook/internal/routing"
)

func TestHashUserIDUsesFixedXXHash64Vectors(t *testing.T) {
	tests := []struct {
		id   uint64
		want uint64
	}{
		{0, 0x34c96acdcadb1bbb},
		{1, 0x9f1ffc793b8a47da},
		{42, 0xa2c396223f8bdbdf},
		{1001, 0xb300ca8ff6be9860},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("user-%d", tt.id), func(t *testing.T) {
			if got := routing.HashUserID(tt.id); got != tt.want {
				t.Fatalf("HashUserID(%d) = %#x, want %#x", tt.id, got, tt.want)
			}
		})
	}
}

func TestRouterRoutesToConfiguredClusterAndGeneratedTables(t *testing.T) {
	slotMap := alternatingSlots()
	writer0 := &sql.DB{}
	writer1 := &sql.DB{}
	router, err := routing.New(slotMap, map[string]*sql.DB{"0": writer0, "1": writer1})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	stateTable := regexp.MustCompile(`^user_book_state_[0-9]{3}$`)
	outboxTable := regexp.MustCompile(`^outbox_event_[0-9]{2}$`)
	for id := uint64(0); id < 10000; id++ {
		route := router.Route(id)
		if !stateTable.MatchString(route.StateTable) {
			t.Fatalf("Route(%d).StateTable = %q, not an allowed state table", id, route.StateTable)
		}
		if !outboxTable.MatchString(route.OutboxTable) {
			t.Fatalf("Route(%d).OutboxTable = %q, not an allowed outbox table", id, route.OutboxTable)
		}
		if route.SlotID > 255 {
			t.Fatalf("Route(%d).SlotID = %d, want 0..255", id, route.SlotID)
		}
		if route.ClusterID != slotMap[route.SlotID] {
			t.Fatalf("Route(%d).ClusterID = %q, want %q", id, route.ClusterID, slotMap[route.SlotID])
		}
		if route.Writer != map[string]*sql.DB{"0": writer0, "1": writer1}[route.ClusterID] {
			t.Fatalf("Route(%d).Writer did not match cluster %q", id, route.ClusterID)
		}
	}
}

func TestRouterRejectsUnknownClusterAssignment(t *testing.T) {
	slotMap := alternatingSlots()
	slotMap[255] = "missing"

	if _, err := routing.New(slotMap, map[string]*sql.DB{"0": &sql.DB{}, "1": &sql.DB{}}); err == nil {
		t.Fatal("New() error = nil, want error for unknown cluster")
	}
}

func TestRouterRejectsNilClusterWriter(t *testing.T) {
	if _, err := routing.New(alternatingSlots(), map[string]*sql.DB{"0": &sql.DB{}, "1": nil}); err == nil {
		t.Fatal("New() error = nil, want error for nil cluster writer")
	}
}

func TestRouterOwnsValidatedClusterAssignments(t *testing.T) {
	// Break caught: retaining the caller-owned map lets a later mutation replace
	// a validated writer with an unvalidated or nil connection.
	writer0 := &sql.DB{}
	writer1 := &sql.DB{}
	clusters := map[string]*sql.DB{"0": writer0, "1": writer1}
	router, err := routing.New(alternatingSlots(), clusters)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	routeBefore := router.Route(42)
	clusters[routeBefore.ClusterID] = &sql.DB{}
	routeAfter := router.Route(42)
	if routeAfter.Writer != routeBefore.Writer {
		t.Fatalf("Route(42).Writer changed after caller map mutation")
	}
}

func alternatingSlots() [256]string {
	var slots [256]string
	for i := range slots {
		slots[i] = fmt.Sprintf("%d", i&1)
	}
	return slots
}
