package broker

import (
	"net"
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
}

func (c *Client) Close() {
	c.Conn.Close()
	c.Broker.RemoveClient(c)
}

func NewClient(conn net.Conn, b *Broker) *Client {
	return &Client{
		Conn:          conn,
		Broker:        b,
		Subscriptions: make(map[string]byte)}
}
