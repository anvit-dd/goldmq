package broker

import (
	"errors"
	"net"
	"sync"
	"time"

	"github.com/anvit-dd/goldmq/internal/packets"
)

type Client struct {
	Conn       net.Conn
	Broker     *Broker
	Session    *Session
	LastPacket time.Time
	SendQ      chan []byte
	Done       chan struct{}
	closeOnce  sync.Once
}

type Session struct {
	ClientID        string
	KeepAlive       uint16
	CleanSession    bool
	Subscriptions   map[string]*SessionSubscription
	ConnectedClient *Client
	NextPacketID    uint16
	InFlightIn      map[uint16]*InFlightIn
	InFlightOut     map[uint16]*InFlightOut
	Pending         []*packets.PublishPacket
	mu              sync.RWMutex
}

func (c *Client) Close() {
	c.closeOnce.Do(func() {
		close(c.Done)
		_ = c.Conn.Close()
		c.Broker.RemoveClient(c)
	})
}

func NewClient(conn net.Conn, b *Broker) *Client {
	return &Client{
		Conn:   conn,
		Broker: b,
		SendQ:  make(chan []byte, b.queueSize),
		Done:   make(chan struct{}),
	}
}

func NewSession() *Session {
	return &Session{
		Subscriptions: make(map[string]*SessionSubscription),
		InFlightIn:    map[uint16]*InFlightIn{},
		InFlightOut:   map[uint16]*InFlightOut{},
		Pending:       make([]*packets.PublishPacket, 0),
		NextPacketID:  1,
	}
}

func (s *Session) NextOutboundPacketID() uint16 {
	s.mu.Lock()
	defer s.mu.Unlock()

	packetID := s.NextPacketID
	s.NextPacketID++

	if s.NextPacketID == 0 {
		s.NextPacketID = 1
	}
	if packetID == 0 {
		packetID = 1
		s.NextPacketID = 2
	}

	return packetID
}

//func (s *Session) AttachClient(c *Client) {
//	s.ConnectedClient = c
//	c.Session = s
//}

func (c *Client) Enqueue(msg []byte) error {
	select {
	case <-c.Done:
		return errors.New("client has closed")
	default:
	}
	select {
	case c.SendQ <- msg:
		return nil
	default:
		return errors.New("send queue full")
	}
}

func (c *Client) StartWriter() {
	go func() {
		for {
			select {
			case <-c.Done:
				return
			case msg := <-c.SendQ:
				if _, err := c.Conn.Write(msg); err != nil {
					c.Close()
					return
				}
			}
		}
	}()
}
