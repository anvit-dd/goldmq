package broker

import (
	"log"
	"sync"
	"time"
)

type Broker struct {
	clients  map[string]*Client
	topics   map[string][]*Client
	subs     *TopicRegistry
	retained map[string][]byte
	mu       sync.Mutex
}

func NewBroker() *Broker {
	return &Broker{
		clients:  make(map[string]*Client),
		topics:   make(map[string][]*Client),
		retained: make(map[string][]byte),
		subs:     CreateTopicRegistry(),
	}
}

func (b *Broker) RemoveClient(client *Client) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.clients, client.ID)
	b.subs.RemoveClient(client.ID)
}

func (b *Broker) RegisterClient(client *Client) {
	if client.ID == "" {
		return
	}
	b.mu.Lock()
	existing := b.clients[client.ID]
	b.touchClient(client)
	b.clients[client.ID] = client
	b.mu.Unlock()
	// Close old connection outside the lock
	if existing != nil && existing != client {
		log.Printf("Client %s reconnected, closing old connection", client.ID)
		existing.Connected = false
		_ = existing.Conn.Close()
	}
}

func (b *Broker) touchClient(client *Client) {
	client.Connected = true
	client.LastPacket = time.Now()
}
