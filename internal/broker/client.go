package broker

import (
	"errors"
	"net"
	"sync"
	"time"
)

type Client struct {
	ID            string
	Conn          net.Conn
	Broker        *Broker
	KeepAlive     uint16
	LastPacket    time.Time
	Subscriptions map[string]byte // Topic -> QoS level
	Connected     bool
	SendQ         chan []byte
	Done          chan struct{}
	closeOnce     sync.Once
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
		Conn:          conn,
		Broker:        b,
		Subscriptions: make(map[string]byte),
		SendQ:         make(chan []byte, b.queueSize),
		Done:          make(chan struct{}),
	}
}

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
