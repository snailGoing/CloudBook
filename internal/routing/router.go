// Package routing maps users to their configured MySQL writer and generated
// physical table allowlists.
package routing

import (
	"database/sql"
	"encoding/binary"
	"fmt"

	"github.com/cespare/xxhash/v2"
)

// Route identifies all storage locations for a user's request.
type Route struct {
	ClusterID   string
	Writer      *sql.DB
	SlotID      uint16
	StateTable  string
	OutboxTable string
}

// Router holds a fully validated slot-to-cluster assignment and the table
// allowlists derived from the fixed shard layout.
type Router struct {
	slotMap      [256]string
	clusters     map[string]*sql.DB
	stateTables  [128]string
	outboxTables [4]string
}

// New validates every configured slot against available cluster writers.
func New(slotMap [256]string, clusters map[string]*sql.DB) (*Router, error) {
	if len(clusters) == 0 {
		return nil, fmt.Errorf("at least one cluster writer is required")
	}
	for clusterID, writer := range clusters {
		if clusterID == "" || writer == nil {
			return nil, fmt.Errorf("cluster %q must have a writer", clusterID)
		}
	}
	for slotID, clusterID := range slotMap {
		if clusterID == "" {
			return nil, fmt.Errorf("slot %d has no cluster assignment", slotID)
		}
		if _, ok := clusters[clusterID]; !ok {
			return nil, fmt.Errorf("slot %d references unknown cluster %q", slotID, clusterID)
		}
	}

	ownedClusters := make(map[string]*sql.DB, len(clusters))
	for clusterID, writer := range clusters {
		ownedClusters[clusterID] = writer
	}
	router := &Router{slotMap: slotMap, clusters: ownedClusters}
	for i := range router.stateTables {
		router.stateTables[i] = fmt.Sprintf("user_book_state_%03d", i)
	}
	for i := range router.outboxTables {
		router.outboxTables[i] = fmt.Sprintf("outbox_event_%02d", i)
	}
	return router, nil
}

// HashUserID uses the v7 xxHash64 contract: an unsigned user ID encoded as
// eight big-endian bytes and hashed with seed zero.
func HashUserID(userID uint64) uint64 {
	var input [8]byte
	binary.BigEndian.PutUint64(input[:], userID)
	return xxhash.Sum64(input[:])
}

// Route deterministically derives the slot, cluster, state table, and outbox
// table for one user.
func (r *Router) Route(userID uint64) Route {
	hash := HashUserID(userID)
	slotID := uint16(hash & 255)
	clusterID := r.slotMap[slotID]
	return Route{
		ClusterID:   clusterID,
		Writer:      r.clusters[clusterID],
		SlotID:      slotID,
		StateTable:  r.stateTables[(hash>>8)&127],
		OutboxTable: r.outboxTables[(hash>>15)&3],
	}
}
