package broker

import (
	"net"
	"time"
)

type Client struct {
	ID            string
	Conn          net.Conn
	KeepAlive     uint16
	LastPacket    time.Time
	Subscriptions map[string]byte // Topic -> QoS level
	Connected     bool
}

func NewClient(conn net.Conn) *Client {
	return &Client{
		Conn:          conn,
		Subscriptions: make(map[string]byte)}
}
