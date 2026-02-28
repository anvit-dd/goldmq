package broker

import (
	"log"
	"sync"
	"time"
)

type Broker struct {
	clients  map[string]*Client
	topics   map[string][]*Client
	retained map[string][]byte
	mu       sync.Mutex
}

func NewBroker() *Broker {
	return &Broker{
		clients:  make(map[string]*Client),
		topics:   make(map[string][]*Client),
		retained: make(map[string][]byte),
	}
}

func (b *Broker) RegisterClient(client *Client) {
	if client.ID == "" {
		return
	}
	b.mu.Lock()
	existing := b.clients[client.ID]
	client.Connected = true
	client.LastPacket = time.Now()
	b.clients[client.ID] = client
	b.mu.Unlock()
	// Close old connection outside the lock
	if existing != nil && existing != client {
		log.Printf("Client %s reconnected, closing old connection", client.ID)
		existing.Connected = false
		_ = existing.Conn.Close()
	}
}
