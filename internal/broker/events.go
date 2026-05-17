package broker

import (
	"sync"
	"sync/atomic"
	"time"
)

type Event struct {
	Type     string    `json:"type"`
	ClientID string    `json:"client_id,omitempty"`
	Topic    string    `json:"topic,omitempty"`
	Action   string    `json:"action,omitempty"`
	QoS      byte      `json:"qos,omitempty"`
	Retain   bool      `json:"retain,omitempty"`
	Time     time.Time `json:"time"`
	Message  string    `json:"message,omitempty"`
}

type EventBus struct {
	mu   sync.RWMutex
	subs map[chan Event]struct{}
}

func NewEventBus() *EventBus {
	return &EventBus{subs: map[chan Event]struct{}{}}
}

func (e *EventBus) Subscribe() chan Event {
	ch := make(chan Event, 64)
	e.mu.Lock()
	e.subs[ch] = struct{}{}
	e.mu.Unlock()
	return ch
}

func (e *EventBus) Unsubscribe(ch chan Event) {
	e.mu.Lock()
	delete(e.subs, ch)
	close(ch)
	e.mu.Unlock()
}

func (e *EventBus) Publish(event Event) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	for ch := range e.subs {
		select {
		case ch <- event:
		default:
		}
	}
}

type Metrics struct {
	Connections    atomic.Int64
	Messages       atomic.Int64
	Subscriptions  atomic.Int64
	Dropped        atomic.Int64
	Retries        atomic.Int64
	Denied         atomic.Int64
	Inflight       atomic.Int64
	RetainedWrites atomic.Int64
}

func NewMetrics() *Metrics { return &Metrics{} }

func (m *Metrics) IncConnections()   { m.Connections.Add(1) }
func (m *Metrics) IncMessages()      { m.Messages.Add(1) }
func (m *Metrics) IncSubscriptions() { m.Subscriptions.Add(1) }
func (m *Metrics) IncDropped()       { m.Dropped.Add(1) }
func (m *Metrics) IncRetries()       { m.Retries.Add(1) }
func (m *Metrics) IncDenied()        { m.Denied.Add(1) }
