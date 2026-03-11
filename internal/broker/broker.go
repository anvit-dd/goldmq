package broker

import (
	"sync"
)

type Broker struct {
	sessions  map[string]*Session
	subs      *TopicRegistry
	retained  map[string][]byte
	queueSize int
	mu        sync.RWMutex
}

func NewBroker() *Broker {
	return &Broker{
		sessions:  make(map[string]*Session),
		retained:  make(map[string][]byte),
		queueSize: 256,
		subs:      CreateTopicRegistry(),
	}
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
	}
}

func (b *Broker) RegisterSession(session *Session) {
	if session.ClientID == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sessions[session.ClientID] = session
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
