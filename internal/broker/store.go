package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	badger "github.com/dgraph-io/badger/v4"
)

type Store interface {
	SaveSession(*Session) error
	DeleteSession(clientID string) error
	LoadSessions() ([]*Session, error)
	SaveRetained(RetainedMessage) error
	DeleteRetained(topic string) error
	LoadRetained() ([]RetainedMessage, error)
	SaveQoSState(QoSState) error
	DeleteQoSState(direction, clientID string, packetID uint16) error
	LoadQoSStates() ([]QoSState, error)
	SaveQueue(clientID string, msg QueuedMessage) error
	DeleteQueue(clientID string, seq uint64) error
	LoadQueues() (map[string][]QueuedMessage, error)
	Close() error
}

type RetainedMessage struct {
	Topic     string
	Payload   []byte
	QoS       byte
	UpdatedAt time.Time
}

type QoSState struct {
	ClientID  string
	PacketID  uint16
	Direction string
	State     string
	Topic     string
	Payload   []byte
	QoS       byte
	Retain    bool
	Dup       bool
	CreatedAt time.Time
	UpdatedAt time.Time
}

type QueuedMessage struct {
	Seq       uint64
	Topic     string
	Payload   []byte
	QoS       byte
	Retain    bool
	CreatedAt time.Time
}

type MemoryStore struct {
	mu       sync.RWMutex
	sessions map[string]*Session
	retained map[string]RetainedMessage
	qos      map[string]QoSState
	queues   map[string]map[uint64]QueuedMessage
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		sessions: map[string]*Session{},
		retained: map[string]RetainedMessage{},
		qos:      map[string]QoSState{},
		queues:   map[string]map[uint64]QueuedMessage{},
	}
}

func (m *MemoryStore) SaveSession(s *Session) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sessions[s.ClientID] = cloneSession(s)
	return nil
}

func (m *MemoryStore) DeleteSession(clientID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.sessions, clientID)
	delete(m.queues, clientID)
	return nil
}

func (m *MemoryStore) LoadSessions() ([]*Session, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*Session, 0, len(m.sessions))
	for _, s := range m.sessions {
		out = append(out, cloneSession(s))
	}
	return out, nil
}

func (m *MemoryStore) SaveRetained(r RetainedMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.retained[r.Topic] = r
	return nil
}

func (m *MemoryStore) DeleteRetained(topic string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.retained, topic)
	return nil
}

func (m *MemoryStore) LoadRetained() ([]RetainedMessage, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]RetainedMessage, 0, len(m.retained))
	for _, r := range m.retained {
		out = append(out, r)
	}
	return out, nil
}

func (m *MemoryStore) SaveQoSState(q QoSState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.qos[qosKey(q.Direction, q.ClientID, q.PacketID)] = q
	return nil
}

func (m *MemoryStore) DeleteQoSState(direction, clientID string, packetID uint16) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.qos, qosKey(direction, clientID, packetID))
	return nil
}

func (m *MemoryStore) LoadQoSStates() ([]QoSState, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]QoSState, 0, len(m.qos))
	for _, q := range m.qos {
		out = append(out, q)
	}
	return out, nil
}

func (m *MemoryStore) SaveQueue(clientID string, msg QueuedMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.queues[clientID] == nil {
		m.queues[clientID] = map[uint64]QueuedMessage{}
	}
	m.queues[clientID][msg.Seq] = msg
	return nil
}

func (m *MemoryStore) DeleteQueue(clientID string, seq uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.queues[clientID] != nil {
		delete(m.queues[clientID], seq)
	}
	return nil
}

func (m *MemoryStore) LoadQueues() (map[string][]QueuedMessage, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := map[string][]QueuedMessage{}
	for clientID, msgs := range m.queues {
		for _, msg := range msgs {
			out[clientID] = append(out[clientID], msg)
		}
	}
	return out, nil
}

func (m *MemoryStore) Close() error { return nil }

type BadgerStore struct {
	db *badger.DB
}

func NewBadgerStore(path string) (*BadgerStore, error) {
	opts := badger.DefaultOptions(path).WithLogger(nil)
	db, err := badger.Open(opts)
	if err != nil {
		return nil, err
	}
	return &BadgerStore{db: db}, nil
}

func (b *BadgerStore) put(key string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return b.db.Update(func(txn *badger.Txn) error {
		return txn.Set([]byte(key), data)
	})
}

func (b *BadgerStore) delete(key string) error {
	return b.db.Update(func(txn *badger.Txn) error {
		return txn.Delete([]byte(key))
	})
}

func (b *BadgerStore) scan(prefix string, fn func([]byte) error) error {
	return b.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		p := []byte(prefix)
		for it.Seek(p); it.ValidForPrefix(p); it.Next() {
			item := it.Item()
			err := item.Value(func(v []byte) error {
				cp := append([]byte(nil), v...)
				return fn(cp)
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
}

type storedSession struct {
	ClientID      string
	KeepAlive     uint16
	CleanSession  bool
	Subscriptions map[string]*SessionSubscription
	NextPacketID  uint16
	NextQueueSeq  uint64
	Will          *WillMessage
}

func (b *BadgerStore) SaveSession(s *Session) error {
	ss := storedSession{
		ClientID:      s.ClientID,
		KeepAlive:     s.KeepAlive,
		CleanSession:  s.CleanSession,
		Subscriptions: s.Subscriptions,
		NextPacketID:  s.NextPacketID,
		NextQueueSeq:  s.NextQueueSeq,
		Will:          s.Will,
	}
	return b.put("session:"+s.ClientID, ss)
}

func (b *BadgerStore) DeleteSession(clientID string) error {
	_ = b.delete("session:" + clientID)
	return b.db.Update(func(txn *badger.Txn) error {
		prefixes := []string{"queue:" + clientID + ":", "qos1:out:" + clientID + ":", "qos2:in:" + clientID + ":", "qos2:out:" + clientID + ":"}
		for _, prefix := range prefixes {
			it := txn.NewIterator(badger.DefaultIteratorOptions)
			for it.Seek([]byte(prefix)); it.ValidForPrefix([]byte(prefix)); it.Next() {
				if err := txn.Delete(it.Item().KeyCopy(nil)); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
					it.Close()
					return err
				}
			}
			it.Close()
		}
		return nil
	})
}

func (b *BadgerStore) LoadSessions() ([]*Session, error) {
	var out []*Session
	err := b.scan("session:", func(v []byte) error {
		var ss storedSession
		if err := json.Unmarshal(v, &ss); err != nil {
			return err
		}
		s := NewSession()
		s.ClientID = ss.ClientID
		s.KeepAlive = ss.KeepAlive
		s.CleanSession = ss.CleanSession
		s.Subscriptions = ss.Subscriptions
		s.NextPacketID = ss.NextPacketID
		s.NextQueueSeq = ss.NextQueueSeq
		s.Will = ss.Will
		out = append(out, s)
		return nil
	})
	return out, err
}

func (b *BadgerStore) SaveRetained(r RetainedMessage) error {
	return b.put("retained:"+r.Topic, r)
}

func (b *BadgerStore) DeleteRetained(topic string) error {
	return b.delete("retained:" + topic)
}

func (b *BadgerStore) LoadRetained() ([]RetainedMessage, error) {
	var out []RetainedMessage
	err := b.scan("retained:", func(v []byte) error {
		var r RetainedMessage
		if err := json.Unmarshal(v, &r); err != nil {
			return err
		}
		out = append(out, r)
		return nil
	})
	return out, err
}

func (b *BadgerStore) SaveQoSState(q QoSState) error {
	return b.put(qosKey(q.Direction, q.ClientID, q.PacketID), q)
}

func (b *BadgerStore) DeleteQoSState(direction, clientID string, packetID uint16) error {
	return b.delete(qosKey(direction, clientID, packetID))
}

func (b *BadgerStore) LoadQoSStates() ([]QoSState, error) {
	var out []QoSState
	for _, prefix := range []string{"qos1:", "qos2:"} {
		err := b.scan(prefix, func(v []byte) error {
			var q QoSState
			if err := json.Unmarshal(v, &q); err != nil {
				return err
			}
			out = append(out, q)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (b *BadgerStore) SaveQueue(clientID string, msg QueuedMessage) error {
	return b.put(fmt.Sprintf("queue:%s:%020d", clientID, msg.Seq), msg)
}

func (b *BadgerStore) DeleteQueue(clientID string, seq uint64) error {
	return b.delete(fmt.Sprintf("queue:%s:%020d", clientID, seq))
}

func (b *BadgerStore) LoadQueues() (map[string][]QueuedMessage, error) {
	out := map[string][]QueuedMessage{}
	err := b.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		prefix := []byte("queue:")
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			key := string(it.Item().Key())
			key = strings.TrimPrefix(key, "queue:")
			idx := strings.LastIndex(key, ":")
			if idx < 0 {
				continue
			}
			clientID := key[:idx]
			if err := it.Item().Value(func(v []byte) error {
				var msg QueuedMessage
				if err := json.Unmarshal(v, &msg); err != nil {
					return err
				}
				out[clientID] = append(out[clientID], msg)
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	})
	return out, err
}

func (b *BadgerStore) Close() error {
	return b.db.Close()
}

func qosKey(direction, clientID string, packetID uint16) string {
	if direction == "qos1out" {
		return fmt.Sprintf("qos1:out:%s:%d", clientID, packetID)
	}
	return fmt.Sprintf("qos2:%s:%s:%d", direction, clientID, packetID)
}

func cloneSession(s *Session) *Session {
	cp := NewSession()
	cp.ClientID = s.ClientID
	cp.KeepAlive = s.KeepAlive
	cp.CleanSession = s.CleanSession
	cp.NextPacketID = s.NextPacketID
	cp.NextQueueSeq = s.NextQueueSeq
	cp.Will = s.Will
	for filter, sub := range s.Subscriptions {
		v := *sub
		cp.Subscriptions[filter] = &v
	}
	return cp
}
