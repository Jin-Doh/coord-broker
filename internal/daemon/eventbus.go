package daemon

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

// Standard EventBus topics.
const (
	TopicAll             = "*"
	TopicToolEvent       = "tool_event"
	TopicTicketSatisfied = "ticket_satisfied"
	TopicHardStop        = "hard_stop"
	TopicIncidentEvent   = "incident_event"
)

// TicketSatisfiedEvent notifies subscribers that a zero-token watch predicate fired.
type TicketSatisfiedEvent struct {
	TicketID  string `json:"ticket_id"`
	SessionID string `json:"session_id"`
	WatchKey  string `json:"watch_key,omitempty"`
	Payload   []byte `json:"payload,omitempty"`
}

// HardStopEvent signals a global kill-switch state transition.
type HardStopEvent struct {
	Level       int    `json:"level"`
	KillEpoch   int64  `json:"kill_epoch"`
	Reason      string `json:"reason,omitempty"`
	TriggeredBy string `json:"triggered_by,omitempty"`
	Cleared     bool   `json:"cleared,omitempty"`
}

// Event wraps a single published item on the in-process EventBus.
type Event struct {
	Topic     string
	Timestamp time.Time
	Payload   any
}

type subscriber struct {
	topic string
	ch    chan Event
}

// EventBus provides non-blocking fanout delivery across daemon modules.
// Slow subscribers drop messages instead of stalling publishers.
type EventBus struct {
	mu      sync.RWMutex
	nextID  uint64
	subs    map[uint64]subscriber
	bufSize int
	dropped atomic.Uint64
}

// NewEventBus constructs an EventBus with the given per-subscriber buffer size.
func NewEventBus(bufSize int) *EventBus {
	if bufSize <= 0 {
		bufSize = 64
	}
	return &EventBus{
		subs:    make(map[uint64]subscriber),
		bufSize: bufSize,
	}
}

// Subscribe registers a listener for topic ("" or "*" receives all topics).
// Returns the event channel and an unsubscribe function.
func (b *EventBus) Subscribe(topic string) (<-chan Event, func()) {
	if topic == "" {
		topic = TopicAll
	}
	ch := make(chan Event, b.bufSize)
	b.mu.Lock()
	b.nextID++
	id := b.nextID
	b.subs[id] = subscriber{topic: topic, ch: ch}
	b.mu.Unlock()

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			b.mu.Lock()
			if s, ok := b.subs[id]; ok {
				delete(b.subs, id)
				close(s.ch)
			}
			b.mu.Unlock()
		})
	}
	return ch, unsub
}

// Publish fans out payload to all matching subscribers without blocking.
func (b *EventBus) Publish(topic string, payload any) {
	if b == nil {
		return
	}
	ev := Event{
		Topic:     topic,
		Timestamp: time.Now().UTC(),
		Payload:   payload,
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, s := range b.subs {
		if s.topic != TopicAll && s.topic != topic {
			continue
		}
		select {
		case s.ch <- ev:
		default:
			b.dropped.Add(1)
		}
	}
}

// DroppedCount returns the total number of events dropped due to full subscriber buffers.
func (b *EventBus) DroppedCount() uint64 {
	if b == nil {
		return 0
	}
	return b.dropped.Load()
}

// PublishToolEvent publishes a model.ToolEvent on TopicToolEvent.
func (b *EventBus) PublishToolEvent(ev model.ToolEvent) {
	b.Publish(TopicToolEvent, ev)
}

// PublishTicketSatisfied publishes a TicketSatisfiedEvent on TopicTicketSatisfied.
func (b *EventBus) PublishTicketSatisfied(ev TicketSatisfiedEvent) {
	b.Publish(TopicTicketSatisfied, ev)
}

// PublishHardStop publishes a HardStopEvent on TopicHardStop.
func (b *EventBus) PublishHardStop(ev HardStopEvent) {
	b.Publish(TopicHardStop, ev)
}

// PublishIncident publishes a model.RemoteIncidentSignal on TopicIncidentEvent.
func (b *EventBus) PublishIncident(sig model.RemoteIncidentSignal) {
	b.Publish(TopicIncidentEvent, sig)
}
