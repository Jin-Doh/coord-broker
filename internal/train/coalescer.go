package train

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

// Aging and ejection thresholds (INV-ANTI-STARVATION-AGING).
const (
	AgedHighThreshold       = 20 * time.Minute
	AgedHighDelayThreshold  = 2
	SoloExpressDriftLimit   = 3
	SoloOnlyEjectionCount   = 2
	BlockedEscalateEjection = 3
	DefaultMaxBatchSize     = 8
)

// ErrCyclicDAG is returned when ship_deps contains a cycle.
var ErrCyclicDAG = errors.New("ship_deps contains a dependency cycle")

// MigrationSpec captures optional SQL migration metadata on a ShipItem.
type MigrationSpec struct {
	Seq            int  `json:"seq"`
	Reversible     bool `json:"reversible"`
	ExpandContract bool `json:"expand_contract"`
}

// IsSoloBarrier reports whether spec requires an exclusive Solo Barrier train.
func (m MigrationSpec) IsSoloBarrier() bool {
	return m.Seq > 0 && !m.Reversible && !m.ExpandContract
}

func parseMigrationSpec(raw json.RawMessage) MigrationSpec {
	if len(raw) == 0 {
		return MigrationSpec{}
	}
	var m MigrationSpec
	_ = json.Unmarshal(raw, &m)
	return m
}

// ItemStats carries persisted aging/drift counters derived from ship_events.
type ItemStats struct {
	DelayCount         int
	ExternalDriftCount int
}

// BatchPlan describes the next scheduled train batch.
type BatchPlan struct {
	Items      []model.ShipItem
	Solo       bool
	SoloReason string // migration_barrier | solo_express | solo_only
	AgedHighIDs map[string]bool
}

// KahnTopoSort validates acyclicity of items under deps and returns a deterministic topological order.
// rankFn orders ready nodes (lower rank first, tie-broken by EnqueuedAt then ItemID).
func KahnTopoSort(items []model.ShipItem, deps []model.ShipDep, rankFn func(model.ShipItem) int) ([]model.ShipItem, error) {
	itemMap := make(map[string]model.ShipItem, len(items))
	inDeg := make(map[string]int, len(items))
	adj := make(map[string][]string, len(items))

	for _, it := range items {
		itemMap[it.ItemID] = it
		inDeg[it.ItemID] = 0
	}
	for _, d := range deps {
		if _, ok := itemMap[d.ItemID]; !ok {
			continue
		}
		if _, ok := itemMap[d.DependsOnItemID]; !ok {
			continue
		}
		adj[d.DependsOnItemID] = append(adj[d.DependsOnItemID], d.ItemID)
		inDeg[d.ItemID]++
	}

	ready := make([]string, 0, len(items))
	for id, deg := range inDeg {
		if deg == 0 {
			ready = append(ready, id)
		}
	}
	sortReady := func() {
		sort.Slice(ready, func(i, j int) bool {
			a, b := itemMap[ready[i]], itemMap[ready[j]]
			ra, rb := 10, 10
			if rankFn != nil {
				ra, rb = rankFn(a), rankFn(b)
			}
			if ra != rb {
				return ra < rb
			}
			if !a.EnqueuedAt.Equal(b.EnqueuedAt) {
				return a.EnqueuedAt.Before(b.EnqueuedAt)
			}
			return a.ItemID < b.ItemID
		})
	}

	out := make([]model.ShipItem, 0, len(items))
	for len(ready) > 0 {
		sortReady()
		cur := ready[0]
		ready = ready[1:]
		out = append(out, itemMap[cur])
		for _, nxt := range adj[cur] {
			inDeg[nxt]--
			if inDeg[nxt] == 0 {
				ready = append(ready, nxt)
			}
		}
	}
	if len(out) != len(items) {
		return nil, fmt.Errorf("%w: resolved %d/%d nodes", ErrCyclicDAG, len(out), len(items))
	}
	return out, nil
}

// CheckNoCycle checks whether adding edges creates a cycle across allEdges.
func CheckNoCycle(nodeIDs []string, allEdges []model.ShipDep) error {
	nodeSet := make(map[string]bool, len(nodeIDs))
	items := make([]model.ShipItem, 0, len(nodeIDs))
	for _, id := range nodeIDs {
		if !nodeSet[id] {
			nodeSet[id] = true
			items = append(items, model.ShipItem{ItemID: id})
		}
	}
	for _, e := range allEdges {
		for _, id := range []string{e.ItemID, e.DependsOnItemID} {
			if !nodeSet[id] {
				nodeSet[id] = true
				items = append(items, model.ShipItem{ItemID: id})
			}
		}
	}
	_, err := KahnTopoSort(items, allEdges, nil)
	return err
}

// CoalesceBatch selects and orders the next train batch enforcing:
//   - BLOCKED_ESCALATED skipped
//   - INV-ANTI-STARVATION-AGING: queued_age > 20m OR >=2 delays -> AGED_HIGH slot 0
//   - >=3 external drifts -> Solo Express
//   - ejection_count >= 2 -> solo_only
//   - irreversible migration (!reversible && !expand_contract) -> Solo Barrier
func CoalesceBatch(queued []model.ShipItem, allDeps []model.ShipDep, mergedSet map[string]bool, stats map[string]ItemStats, now time.Time, maxBatch int) (BatchPlan, error) {
	if maxBatch <= 0 {
		maxBatch = DefaultMaxBatchSize
	}
	queuedMap := make(map[string]model.ShipItem, len(queued))
	for _, it := range queued {
		if it.State == StateBlockedEscalated || it.EjectionCount >= BlockedEscalateEjection {
			continue
		}
		queuedMap[it.ItemID] = it
	}
	if len(queuedMap) == 0 {
		return BatchPlan{AgedHighIDs: map[string]bool{}}, nil
	}

	// Build dependency lookup for queued items.
	depsOf := make(map[string][]string, len(queuedMap))
	for _, d := range allDeps {
		if _, ok := queuedMap[d.ItemID]; !ok {
			continue
		}
		if mergedSet[d.DependsOnItemID] {
			continue
		}
		depsOf[d.ItemID] = append(depsOf[d.ItemID], d.DependsOnItemID)
	}

	agedHigh := make(map[string]bool)
	isAgedHigh := func(it model.ShipItem) bool {
		st := stats[it.ItemID]
		return it.Priority == PriorityAgedHigh ||
			(!it.EnqueuedAt.IsZero() && now.Sub(it.EnqueuedAt) > AgedHighThreshold) ||
			st.DelayCount >= AgedHighDelayThreshold
	}
	for _, it := range queuedMap {
		if isAgedHigh(it) {
			agedHigh[it.ItemID] = true
		}
	}

	rank := func(it model.ShipItem) int {
		if agedHigh[it.ItemID] {
			return 0
		}
		if it.Priority == PriorityHotfix {
			return 1
		}
		if it.Priority == PriorityMigrationBarrier {
			return 2
		}
		return 3
	}

	// Collect all active queued items and validate DAG acyclicity.
	eligible := make([]model.ShipItem, 0, len(queuedMap))
	for _, it := range queuedMap {
		eligible = append(eligible, it)
	}
	ordered, err := KahnTopoSort(eligible, allDeps, rank)
	if err != nil {
		return BatchPlan{}, err
	}

	// Helper: item is runnable if every unmerged dep is already in chosenSet.
	hasUnmetDep := func(itemID string, chosen map[string]bool) bool {
		for _, depID := range depsOf[itemID] {
			if _, ok := queuedMap[depID]; !ok {
				// Dependency is blocked/not merged/not queued.
				return true
			}
			if !chosen[depID] {
				return true
			}
		}
		return false
	}

	// Pass 1: Solo items (AGED_HIGH solo express / solo_only / migration_barrier) with satisfied deps.
	emptySet := map[string]bool{}
	for _, it := range ordered {
		if hasUnmetDep(it.ItemID, emptySet) {
			continue
		}
		st := stats[it.ItemID]
		ms := parseMigrationSpec(it.MigrationSpec)
		switch {
		case st.ExternalDriftCount >= SoloExpressDriftLimit:
			return BatchPlan{Items: []model.ShipItem{it}, Solo: true, SoloReason: "solo_express", AgedHighIDs: agedHigh}, nil
		case it.EjectionCount >= SoloOnlyEjectionCount:
			return BatchPlan{Items: []model.ShipItem{it}, Solo: true, SoloReason: "solo_only", AgedHighIDs: agedHigh}, nil
		case ms.IsSoloBarrier() || it.Priority == PriorityMigrationBarrier:
			return BatchPlan{Items: []model.ShipItem{it}, Solo: true, SoloReason: "migration_barrier", AgedHighIDs: agedHigh}, nil
		}
	}

	// Pass 2: Normal coalesced batch, excluding solo-required items, placing AGED_HIGH at slot 0.
	chosen := make(map[string]bool, maxBatch)
	batch := make([]model.ShipItem, 0, maxBatch)
	isSoloRequired := func(it model.ShipItem) bool {
		st := stats[it.ItemID]
		ms := parseMigrationSpec(it.MigrationSpec)
		return st.ExternalDriftCount >= SoloExpressDriftLimit ||
			it.EjectionCount >= SoloOnlyEjectionCount ||
			ms.IsSoloBarrier() ||
			it.Priority == PriorityMigrationBarrier
	}
	for _, it := range ordered {
		if len(batch) >= maxBatch {
			break
		}
		if isSoloRequired(it) {
			continue
		}
		if hasUnmetDep(it.ItemID, chosen) {
			continue
		}
		chosen[it.ItemID] = true
		batch = append(batch, it)
	}
	return BatchPlan{Items: batch, AgedHighIDs: agedHigh}, nil
}
