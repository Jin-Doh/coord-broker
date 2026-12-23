package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
)

// Supported zero-token Event Multiplexer watch kinds.
const (
	WatchGitLabPipeline = "gitlab_pipeline"
	WatchGitLabJob      = "gitlab_job"
	WatchGitLabMR       = "gitlab_mr"
	WatchHTTPHealthz    = "http_healthz"
	WatchSiblingSession = "sibling_session"
	WatchResourceLock   = "resource_lock"
	WatchApprovalToken  = "approval_token"
	WatchTimer          = "timer"
)

// Predicate evaluation modes.
const (
	PredicateAny = "ANY"
	PredicateAll = "ALL"
)

// WatchKey uniquely identifies a deduplicated external condition watched by the multiplexer.
type WatchKey struct {
	Kind      string `json:"kind"`
	Target    string `json:"target"`
	Condition string `json:"condition,omitempty"`
}

// String returns the canonical deduplication key string.
func (k WatchKey) String() string {
	kind := strings.ToLower(strings.TrimSpace(k.Kind))
	target := strings.TrimSpace(k.Target)
	cond := strings.TrimSpace(k.Condition)
	if cond == "" {
		return kind + ":" + target
	}
	return kind + ":" + target + ":" + cond
}

// Validate checks that k uses one of the supported watch kinds and a non-empty target.
func (k WatchKey) Validate() error {
	switch strings.ToLower(strings.TrimSpace(k.Kind)) {
	case WatchGitLabPipeline,
		WatchGitLabJob,
		WatchGitLabMR,
		WatchHTTPHealthz,
		WatchSiblingSession,
		WatchResourceLock,
		WatchApprovalToken,
		WatchTimer:
	default:
		return fmt.Errorf("scheduler: unsupported watch kind %q", k.Kind)
	}
	if strings.TrimSpace(k.Target) == "" {
		return fmt.Errorf("scheduler: watch target is required for kind %q", k.Kind)
	}
	return nil
}

// Predicate specifies a boolean combination (ANY / ALL) of WatchKeys that wakes a ticket.
type Predicate struct {
	Mode string     `json:"mode"` // ANY | ALL
	Keys []WatchKey `json:"keys"`
}

// Normalize validates and canonicalizes mode and keys (deduplicating repeated keys).
func (p Predicate) Normalize() (Predicate, error) {
	mode := strings.ToUpper(strings.TrimSpace(p.Mode))
	if mode == "" {
		mode = PredicateAny
	}
	if mode != PredicateAny && mode != PredicateAll {
		return Predicate{}, fmt.Errorf("scheduler: invalid predicate mode %q (want ANY or ALL)", p.Mode)
	}
	if len(p.Keys) == 0 {
		return Predicate{}, errors.New("scheduler: predicate requires at least one watch key")
	}
	seen := make(map[string]struct{}, len(p.Keys))
	keys := make([]WatchKey, 0, len(p.Keys))
	for _, raw := range p.Keys {
		k := WatchKey{
			Kind:      strings.ToLower(strings.TrimSpace(raw.Kind)),
			Target:    strings.TrimSpace(raw.Target),
			Condition: strings.TrimSpace(raw.Condition),
		}
		if err := k.Validate(); err != nil {
			return Predicate{}, err
		}
		ks := k.String()
		if _, dup := seen[ks]; dup {
			continue
		}
		seen[ks] = struct{}{}
		keys = append(keys, k)
	}
	return Predicate{Mode: mode, Keys: keys}, nil
}

// SatisfiedTicket is emitted when a ticket's ANY/ALL watch predicate becomes satisfied.
type SatisfiedTicket struct {
	TicketID string
	WatchKey WatchKey
	Payload  json.RawMessage
}

// WatchProbeFunc probes a single deduplicated WatchKey.
type WatchProbeFunc func(ctx context.Context, key WatchKey) (satisfied bool, payload json.RawMessage, err error)

type watchEntry struct {
	key         WatchKey
	subscribers map[string]struct{}
	satisfied   bool
	payload     json.RawMessage
}

type ticketSub struct {
	ticketID  string
	mode      string
	keys      []string
	satisfied map[string]json.RawMessage
}

// Multiplexer deduplicates and ref-counts external WatchKey subscriptions across sleeping tickets.
type Multiplexer struct {
	mu      sync.Mutex
	entries map[string]*watchEntry
	tickets map[string]*ticketSub
}

// NewMultiplexer creates an empty zero-token event multiplexer.
func NewMultiplexer() *Multiplexer {
	return &Multiplexer{
		entries: make(map[string]*watchEntry),
		tickets: make(map[string]*ticketSub),
	}
}

// Subscribe registers ticketID for pred, deduplicating shared WatchKeys via ref counting.
// Replaces any prior subscription held by ticketID.
func (m *Multiplexer) Subscribe(ticketID string, pred Predicate) ([]WatchKey, error) {
	ticketID = strings.TrimSpace(ticketID)
	if ticketID == "" {
		return nil, errors.New("scheduler: ticket_id is required")
	}
	norm, err := pred.Normalize()
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.unsubscribeLocked(ticketID)

	sub := &ticketSub{
		ticketID:  ticketID,
		mode:      norm.Mode,
		keys:      make([]string, 0, len(norm.Keys)),
		satisfied: make(map[string]json.RawMessage),
	}
	for _, k := range norm.Keys {
		ks := k.String()
		sub.keys = append(sub.keys, ks)
		entry, ok := m.entries[ks]
		if !ok {
			entry = &watchEntry{
				key:         k,
				subscribers: make(map[string]struct{}),
			}
			m.entries[ks] = entry
		}
		entry.subscribers[ticketID] = struct{}{}
	}
	m.tickets[ticketID] = sub
	return norm.Keys, nil
}

// Unsubscribe removes ticketID from all watched keys and frees zero-ref entries.
func (m *Multiplexer) Unsubscribe(ticketID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unsubscribeLocked(strings.TrimSpace(ticketID))
}

func (m *Multiplexer) unsubscribeLocked(ticketID string) {
	sub, ok := m.tickets[ticketID]
	if !ok {
		return
	}
	delete(m.tickets, ticketID)
	for _, ks := range sub.keys {
		entry, exists := m.entries[ks]
		if !exists {
			continue
		}
		delete(entry.subscribers, ticketID)
		if len(entry.subscribers) == 0 {
			delete(m.entries, ks)
		}
	}
}

// ActiveKeyCount returns the number of unique actively watched keys.
func (m *Multiplexer) ActiveKeyCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.entries)
}

// RefCount returns the number of tickets currently subscribed to key.
func (m *Multiplexer) RefCount(key WatchKey) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.entries[key.String()]
	if !ok {
		return 0
	}
	return len(entry.subscribers)
}

// ActiveKeys returns a snapshot of all unique WatchKeys currently being watched.
func (m *Multiplexer) ActiveKeys() []WatchKey {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]WatchKey, 0, len(m.entries))
	for _, entry := range m.entries {
		out = append(out, entry.key)
	}
	return out
}

// Notify marks key satisfied with payload and returns all tickets whose ANY/ALL predicate is now met.
// Satisfied tickets are automatically unsubscribed and zero-ref keys cleaned up.
func (m *Multiplexer) Notify(key WatchKey, payload json.RawMessage) []SatisfiedTicket {
	ks := key.String()
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.entries[ks]
	if !ok {
		return nil
	}
	entry.satisfied = true
	entry.payload = append(json.RawMessage(nil), payload...)

	// Snapshot subscriber IDs since we may unsubscribe during iteration.
	subIDs := make([]string, 0, len(entry.subscribers))
	for tid := range entry.subscribers {
		subIDs = append(subIDs, tid)
	}

	var ready []SatisfiedTicket
	for _, tid := range subIDs {
		sub, exists := m.tickets[tid]
		if !exists {
			continue
		}
		sub.satisfied[ks] = append(json.RawMessage(nil), payload...)
		if isPredicateSatisfied(sub) {
			merged := aggregatePayload(sub, ks, payload)
			ready = append(ready, SatisfiedTicket{
				TicketID: tid,
				WatchKey: entry.key,
				Payload:  merged,
			})
			m.unsubscribeLocked(tid)
		}
	}
	return ready
}

func isPredicateSatisfied(sub *ticketSub) bool {
	if sub.mode == PredicateAll {
		return len(sub.satisfied) >= len(sub.keys)
	}
	return len(sub.satisfied) > 0
}

func aggregatePayload(sub *ticketSub, lastKey string, lastPayload json.RawMessage) json.RawMessage {
	if sub.mode == PredicateAny {
		if len(lastPayload) > 0 {
			return append(json.RawMessage(nil), lastPayload...)
		}
		return json.RawMessage(fmt.Sprintf(`{"matched_key":%q}`, lastKey))
	}
	combined := make(map[string]json.RawMessage, len(sub.satisfied))
	for k, v := range sub.satisfied {
		if len(v) > 0 {
			combined[k] = v
		} else {
			combined[k] = json.RawMessage(`true`)
		}
	}
	b, err := json.Marshal(combined)
	if err != nil {
		return lastPayload
	}
	return b
}

// PollOnce polls each unique active WatchKey at most once and notifies satisfied subscribers.
func (m *Multiplexer) PollOnce(ctx context.Context, probe WatchProbeFunc) ([]SatisfiedTicket, error) {
	if probe == nil {
		return nil, errors.New("scheduler: watch probe function is required")
	}
	keys := m.ActiveKeys()
	var satisfied []SatisfiedTicket
	for _, k := range keys {
		if ctx.Err() != nil {
			return satisfied, ctx.Err()
		}
		ok, payload, err := probe(ctx, k)
		if err != nil || !ok {
			continue
		}
		satisfied = append(satisfied, m.Notify(k, payload)...)
	}
	return satisfied, nil
}
