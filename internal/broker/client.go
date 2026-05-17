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
	Username   string
	LastPacket time.Time
	SendQ      chan []byte
	Done       chan struct{}
	closeOnce  sync.Once
	graceful   bool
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
	Queue           []QueuedMessage
	NextQueueSeq    uint64
	Will            *WillMessage
	mu              sync.RWMutex
}

type WillMessage struct {
	Topic   string
	Payload []byte
	QoS     byte
	Retain  bool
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
		Queue:         make([]QueuedMessage, 0),
		NextPacketID:  1,
		NextQueueSeq:  1,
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

func (s *Session) NextQueueID() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	seq := s.NextQueueSeq
	s.NextQueueSeq++
	if s.NextQueueSeq == 0 {
		s.NextQueueSeq = 1
	}
	return seq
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
	go c.retryInflight()
}

func (c *Client) retryInflight() {
	interval := c.Broker.config.RetryInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.Done:
			return
		case <-ticker.C:
			if c.Session == nil {
				continue
			}
			c.Session.mu.Lock()
			for packetID, inflight := range c.Session.InFlightOut {
				if inflight == nil || inflight.Message == nil {
					continue
				}
				qos := inflight.QoS
				if qos == 0 {
					continue
				}
				packet, err := inflight.Message.EncodePublishPacketWithDup(packetID, qos, true)
				if err != nil {
					continue
				}
				inflight.RetryCount++
				c.Broker.metrics.IncRetries()
				_ = c.Enqueue(packet)
			}
			c.Session.mu.Unlock()
		}
	}
}
