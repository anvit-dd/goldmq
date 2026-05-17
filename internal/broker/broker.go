package broker

import (
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anvit-dd/goldmq/internal/packets"
	"github.com/anvit-dd/goldmq/internal/protocol"
	"golang.org/x/crypto/bcrypt"
)

type Broker struct {
	config    Config
	store     Store
	sessions  map[string]*Session
	subs      *TopicRegistry
	retained  map[string]RetainedMessage
	queueSize int
	events    *EventBus
	recentMu  sync.RWMutex
	recent    []Event
	recentCap int
	metrics   *Metrics
	startedAt time.Time
	anonSeq   atomic.Uint64
	mu        sync.RWMutex
}

func NewBroker(configs ...Config) *Broker {
	cfg := DefaultConfig()
	if len(configs) > 0 {
		cfg = configs[0]
		if cfg.Addr == "" {
			cfg.Addr = ":1883"
		}
		if cfg.DashboardAddr == "" {
			cfg.DashboardAddr = ":8080"
		}
		if cfg.QueueSize == 0 {
			cfg.QueueSize = 256
		}
		if cfg.RetryInterval == 0 {
			cfg.RetryInterval = 5 * time.Second
		}
	}

	var store Store = NewMemoryStore()
	if cfg.PersistencePath != "" {
		badgerStore, err := NewBadgerStore(cfg.PersistencePath)
		if err != nil {
			log.Printf("badger disabled: %v", err)
		} else {
			store = badgerStore
		}
	}

	b := &Broker{
		config:    cfg,
		store:     store,
		sessions:  make(map[string]*Session),
		retained:  make(map[string]RetainedMessage),
		queueSize: cfg.QueueSize,
		subs:      CreateTopicRegistry(),
		events:    NewEventBus(),
		recentCap: 32,
		metrics:   NewMetrics(),
		startedAt: time.Now(),
	}
	if err := b.restore(); err != nil {
		log.Printf("restore failed: %v", err)
	}
	return b
}

func (b *Broker) restore() error {
	sessions, err := b.store.LoadSessions()
	if err != nil {
		return err
	}
	for _, session := range sessions {
		b.sessions[session.ClientID] = session
		for filter, sub := range session.Subscriptions {
			if err := b.subs.Add(filter, session.ClientID, sub.QoS); err != nil {
				log.Printf("restore sub failed: client=%s filter=%s err=%v", session.ClientID, filter, err)
			}
		}
	}
	retained, err := b.store.LoadRetained()
	if err != nil {
		return err
	}
	for _, msg := range retained {
		b.retained[msg.Topic] = msg
	}
	queues, err := b.store.LoadQueues()
	if err != nil {
		return err
	}
	for clientID, msgs := range queues {
		if session, ok := b.sessions[clientID]; ok {
			session.Queue = append(session.Queue, msgs...)
		}
	}
	qosStates, err := b.store.LoadQoSStates()
	if err != nil {
		return err
	}
	for _, state := range qosStates {
		session := b.sessions[state.ClientID]
		if session == nil {
			continue
		}
		pp := &packets.PublishPacket{
			MessageID: state.PacketID, TopicName: state.Topic, Payload: state.Payload, QoS: state.QoS, Retain: state.Retain, Dup: state.Dup,
		}
		switch state.Direction {
		case "in":
			session.InFlightIn[state.PacketID] = &InFlightIn{PacketID: state.PacketID, MessageStatus: AwaitPUBREL, Message: pp, CreatedAt: state.CreatedAt}
		case "out", "qos1out":
			status := AwaitPUBACK
			if state.Direction == "out" {
				status = AwaitPUBREC
				if state.State == "sent_pubrel" {
					status = AwaitPUBCOMP
				}
			}
			session.InFlightOut[state.PacketID] = &InFlightOut{PacketID: state.PacketID, MessageStatus: status, Message: pp, QoS: state.QoS, CreatedAt: state.CreatedAt}
		}
	}
	return nil
}

func (b *Broker) recordEvent(event Event) {
	b.recentMu.Lock()
	if b.recentCap <= 0 {
		b.recentCap = 32
	}
	if len(b.recent) >= b.recentCap {
		copy(b.recent, b.recent[1:])
		b.recent[len(b.recent)-1] = event
	} else {
		b.recent = append(b.recent, event)
	}
	b.recentMu.Unlock()
	b.events.Publish(event)
}

func (b *Broker) SnapshotRecent() []Event {
	b.recentMu.RLock()
	defer b.recentMu.RUnlock()
	out := make([]Event, len(b.recent))
	copy(out, b.recent)
	return out
}

func (b *Broker) RemoveClient(client *Client) {
	if client == nil || client.Session == nil {
		return
	}

	clientID := client.Session.ClientID

	b.mu.Lock()
	defer b.mu.Unlock()

	session, ok := b.sessions[clientID]
	if !ok {
		return
	}
	if session.ConnectedClient == client {
		session.ConnectedClient = nil
	}
	if session.CleanSession {
		delete(b.sessions, clientID)
		b.subs.RemoveClient(clientID)
		_ = b.store.DeleteSession(clientID)
		return
	}
	_ = b.store.SaveSession(session)
}

func (b *Broker) RegisterSession(session *Session) {
	if session.ClientID == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sessions[session.ClientID] = session
	_ = b.store.SaveSession(session)
}

func (b *Broker) AttachClient(session *Session, client *Client) {
	if session == nil || client == nil || session.ClientID == "" {
		return
	}
	b.mu.Lock()
	existing := session.ConnectedClient
	session.ConnectedClient = client
	client.Session = session
	b.sessions[session.ClientID] = session
	b.mu.Unlock()

	if existing != nil && existing != client {
		_ = existing.Conn.Close()
	}
	_ = b.store.SaveSession(session)
}

func (b *Broker) DetachClient(client *Client) {
	if client == nil || client.Session == nil {
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	session := client.Session
	if session.ConnectedClient == client {
		session.ConnectedClient = nil
	}
	_ = b.store.SaveSession(session)
}

func (b *Broker) GetConnectedClient(clientID string) (*Client, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	session, ok := b.sessions[clientID]
	if !ok || session.ConnectedClient == nil {
		return nil, false
	}
	return session.ConnectedClient, true
}

func (b *Broker) GetOrCreateSession(clientID string, keepAlive uint16, cleanSession bool) (*Session, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if cleanSession {
		if existingSession, ok := b.sessions[clientID]; ok {
			if existingSession.ConnectedClient != nil {
				_ = existingSession.ConnectedClient.Conn.Close()
			}
			b.subs.RemoveClient(clientID)
			_ = b.store.DeleteSession(clientID)
		}
		session := NewSession()
		session.ClientID = clientID
		session.KeepAlive = keepAlive
		session.CleanSession = true
		b.sessions[clientID] = session
		return session, false
	}

	if existingSession, ok := b.sessions[clientID]; ok {
		existingSession.KeepAlive = keepAlive
		existingSession.CleanSession = cleanSession
		return existingSession, true
	}

	session := NewSession()
	session.ClientID = clientID
	session.KeepAlive = keepAlive
	session.CleanSession = cleanSession
	b.sessions[clientID] = session
	return session, false
}

func (b *Broker) nextAssignedClientID() string {
	return fmt.Sprintf("goldmq-auto-%d-%d", time.Now().UnixNano(), b.anonSeq.Add(1))
}

func (b *Broker) Close() error {
	return b.store.Close()
}

func (b *Broker) authenticate(username string, password []byte) byte {
	if len(b.config.Users) == 0 {
		return protocol.ConnAccepted
	}
	hash, ok := b.config.Users[username]
	if !ok {
		return protocol.ConnRefusedBadCredentials
	}
	if bcrypt.CompareHashAndPassword([]byte(hash), password) != nil {
		return protocol.ConnRefusedBadCredentials
	}
	return protocol.ConnAccepted
}

func (b *Broker) authorize(username, action, topic string) bool {
	if len(b.config.ACL) == 0 {
		return true
	}
	for _, rule := range b.config.ACL {
		if rule.Username != "" && rule.Username != username {
			continue
		}
		if rule.Action != "" && rule.Action != action {
			continue
		}
		if ok, _ := protocol.ValidateFilter(rule.Filter); ok && topicMatchesFilter(rule.Filter, topic) {
			return true
		}
	}
	b.metrics.IncDenied()
	b.recordEvent(Event{Type: "acl_denied", ClientID: username, Topic: topic, Action: action, Time: time.Now()})
	return false
}

func (b *Broker) publishWill(c *Client) {
	if c == nil || c.Session == nil || c.Session.Will == nil || c.graceful {
		return
	}
	will := c.Session.Will
	pp := packets.PublishPacket{
		TopicName: will.Topic,
		Payload:   will.Payload,
		QoS:       will.QoS,
		Retain:    will.Retain,
	}
	_ = b.routePublish(nil, pp)
	c.Session.Will = nil
}

func (b *Broker) persistRetained(msg RetainedMessage) {
	if msg.Payload == nil {
		_ = b.store.DeleteRetained(msg.Topic)
		return
	}
	_ = b.store.SaveRetained(msg)
}

var errNotAuthorized = errors.New("not authorized")
