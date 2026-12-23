package mvcc

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
)

// RegenRule describes a deferred code-generation rule triggered by matching source globs.
type RegenRule struct {
	RuleID       string   `json:"rule_id"`
	TriggerGlobs []string `json:"trigger_globs"`
	OutputGlobs  []string `json:"output_globs"`
	Command      []string `json:"command,omitempty"`
}

// DeferredRegenManifest captures deferred regeneration work triggered by a set of changed files.
type DeferredRegenManifest struct {
	RepoRoot         string      `json:"repo_root"`
	BaseOID          string      `json:"base_oid"`
	Rules            []RegenRule `json:"rules"`
	TriggeredRuleIDs []string    `json:"triggered_rule_ids"`
	TriggerTreeHash  string      `json:"trigger_tree_hash"`
	CreatedAt        time.Time   `json:"created_at"`
}

// BuildDeferredRegenManifest evaluates changedPaths against rules and builds a deterministic manifest.
func BuildDeferredRegenManifest(repoRoot, baseOID string, changedPaths []string, rules []RegenRule) (DeferredRegenManifest, error) {
	normPaths := make([]string, 0, len(changedPaths))
	seenPath := make(map[string]struct{}, len(changedPaths))
	for _, p := range changedPaths {
		rel := NormalizeRelPath(p)
		if rel == "" {
			continue
		}
		if _, dup := seenPath[rel]; !dup {
			seenPath[rel] = struct{}{}
			normPaths = append(normPaths, rel)
		}
	}
	sort.Strings(normPaths)

	triggered := make([]RegenRule, 0)
	triggeredIDs := make([]string, 0)
	for _, rule := range rules {
		matched := false
		for _, p := range normPaths {
			for _, g := range rule.TriggerGlobs {
				if MatchGlob(g, p) {
					matched = true
					break
				}
			}
			if matched {
				break
			}
		}
		if matched {
			triggered = append(triggered, rule)
			triggeredIDs = append(triggeredIDs, rule.RuleID)
		}
	}
	sort.Strings(triggeredIDs)
	sort.Slice(triggered, func(i, j int) bool { return triggered[i].RuleID < triggered[j].RuleID })

	hashInput := struct {
		BaseOID          string   `json:"base_oid"`
		TriggeredRuleIDs []string `json:"triggered_rule_ids"`
		ChangedPaths     []string `json:"changed_paths"`
	}{
		BaseOID:          baseOID,
		TriggeredRuleIDs: triggeredIDs,
		ChangedPaths:     normPaths,
	}
	triggerHash, err := crypto.CanonicalSHA256(hashInput)
	if err != nil {
		return DeferredRegenManifest{}, fmt.Errorf("hash regen manifest: %w", err)
	}

	return DeferredRegenManifest{
		RepoRoot:         repoRoot,
		BaseOID:          baseOID,
		Rules:            triggered,
		TriggeredRuleIDs: triggeredIDs,
		TriggerTreeHash:  triggerHash,
		CreatedAt:        time.Now().UTC(),
	}, nil
}

// RegenCacheKey keys cached regeneration artifacts by (rule_id, trigger_tree_hash).
type RegenCacheKey struct {
	RuleID          string
	TriggerTreeHash string
}

// RegenCache is a concurrency-safe cache mapping (rule_id, trigger_tree_hash) -> artifact_tree_oid.
type RegenCache struct {
	mu      sync.RWMutex
	entries map[RegenCacheKey]string
}

// NewRegenCache constructs an empty RegenCache.
func NewRegenCache() *RegenCache {
	return &RegenCache{
		entries: make(map[RegenCacheKey]string),
	}
}

// Get retrieves the cached artifact tree OID for (ruleID, triggerTreeHash).
func (c *RegenCache) Get(ruleID, triggerTreeHash string) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	oid, ok := c.entries[RegenCacheKey{RuleID: ruleID, TriggerTreeHash: triggerTreeHash}]
	return oid, ok
}

// Put stores artifactTreeOID for (ruleID, triggerTreeHash).
func (c *RegenCache) Put(ruleID, triggerTreeHash, artifactTreeOID string) {
	if ruleID == "" || triggerTreeHash == "" || artifactTreeOID == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[RegenCacheKey{RuleID: ruleID, TriggerTreeHash: triggerTreeHash}] = artifactTreeOID
}

// Delete removes the entry for (ruleID, triggerTreeHash).
func (c *RegenCache) Delete(ruleID, triggerTreeHash string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, RegenCacheKey{RuleID: ruleID, TriggerTreeHash: triggerTreeHash})
}

// Len returns the number of cached entries.
func (c *RegenCache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.entries)
}
