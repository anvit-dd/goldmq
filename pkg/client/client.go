package client

import (
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/anvit-dd/goldmq/internal/packets"
	"github.com/anvit-dd/goldmq/internal/protocol"
)

type Handler func(topic string, payload []byte)

type Options struct {
	Addr         string
	ClientID     string
	Username     string
	Password     string
	CleanSession bool
	KeepAlive    uint16
	TLS          bool
	InsecureTLS  bool
}

type Client struct {
	conn     net.Conn
	opts     Options
	handlers map[string]Handler
	nextID   uint16
	mu       sync.Mutex
}

func Connect(opts Options) (*Client, error) {
	if opts.Addr == "" {
		opts.Addr = "127.0.0.1:1883"
	}
	if opts.KeepAlive == 0 {
		opts.KeepAlive = 30
	}
	var conn net.Conn
	var err error
	if opts.TLS {
		conn, err = tls.Dial("tcp", opts.Addr, &tls.Config{InsecureSkipVerify: opts.InsecureTLS})
	} else {
		conn, err = net.Dial("tcp", opts.Addr)
	}
	if err != nil {
		return nil, err
	}
	c := &Client{conn: conn, opts: opts, handlers: map[string]Handler{}, nextID: 1}
	if err := c.sendConnect(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	fh, payload, err := protocol.ReadPacket(conn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if fh>>4 != protocol.CONNACK || len(payload) != 2 || payload[1] != 0 {
		_ = conn.Close()
		return nil, fmt.Errorf("connect refused: %v", payload)
	}
	go c.readLoop()
	go c.pingLoop()
	return c, nil
}

func (c *Client) sendConnect() error {
	flags := byte(0)
	if c.opts.CleanSession {
		flags |= 0x02
	}
	if c.opts.Username != "" {
		flags |= 0x80
	}
	if c.opts.Password != "" {
		flags |= 0x40
	}
	var body []byte
	body = appendString(body, "MQTT")
	body = append(body, 4, flags)
	body = appendUint16(body, c.opts.KeepAlive)
	body = appendString(body, c.opts.ClientID)
	if c.opts.Username != "" {
		body = appendString(body, c.opts.Username)
	}
	if c.opts.Password != "" {
		body = appendBinary(body, []byte(c.opts.Password))
	}
	packet := append([]byte{protocol.CONNECT << 4}, protocol.EncodeRemainingLength(len(body))...)
	packet = append(packet, body...)
	_, err := c.conn.Write(packet)
	return err
}

func (c *Client) Publish(topic string, payload []byte, qos byte, retain bool) error {
	packetID := uint16(0)
	if qos > 0 {
		packetID = c.nextPacketID()
	}
	pp := packets.PublishPacket{TopicName: topic, Payload: payload, QoS: qos, Retain: retain}
	packet, err := pp.EncodePublishPacket(packetID, qos)
	if err != nil {
		return err
	}
	_, err = c.conn.Write(packet)
	return err
}

func (c *Client) Subscribe(filter string, qos byte, handler Handler) error {
	packetID := c.nextPacketID()
	c.handlers[filter] = handler
	body := appendUint16(nil, packetID)
	body = appendString(body, filter)
	body = append(body, qos)
	packet := append([]byte{protocol.SUBSCRIBE<<4 | 0x02}, protocol.EncodeRemainingLength(len(body))...)
	packet = append(packet, body...)
	_, err := c.conn.Write(packet)
	return err
}

func (c *Client) Unsubscribe(filter string) error {
	packetID := c.nextPacketID()
	body := appendUint16(nil, packetID)
	body = appendString(body, filter)
	packet := append([]byte{protocol.UNSUBSCRIBE<<4 | 0x02}, protocol.EncodeRemainingLength(len(body))...)
	packet = append(packet, body...)
	_, err := c.conn.Write(packet)
	return err
}

func (c *Client) Disconnect() error {
	_, err := c.conn.Write([]byte{protocol.DISCONNECT << 4, 0})
	_ = c.conn.Close()
	return err
}

func (c *Client) nextPacketID() uint16 {
	c.mu.Lock()
	defer c.mu.Unlock()
	id := c.nextID
	c.nextID++
	if c.nextID == 0 {
		c.nextID = 1
	}
	return id
}

func (c *Client) readLoop() {
	for {
		fh, payload, err := protocol.ReadPacket(c.conn)
		if err != nil {
			return
		}
		switch fh >> 4 {
		case protocol.PUBLISH:
			pp, err := packets.ParsePublish(fh, payload)
			if err == nil {
				for filter, handler := range c.handlers {
					if match(filter, pp.TopicName) {
						go handler(pp.TopicName, pp.Payload)
					}
				}
				if pp.QoS == 1 {
					_, _ = c.conn.Write(pp.CreatePUBACK())
				}
				if pp.QoS == 2 {
					_, _ = c.conn.Write(packets.CreatePUBREC(pp.MessageID))
				}
			}
		case protocol.PUBREC:
			if id, err := packets.ParsePacketID(payload); err == nil {
				_, _ = c.conn.Write(packets.CreatePUBREL(id))
			}
		case protocol.PUBREL:
			if id, err := packets.ParsePacketID(payload); err == nil {
				_, _ = c.conn.Write(packets.CreatePUBCOMP(id))
			}
		}
	}
}

func (c *Client) pingLoop() {
	if c.opts.KeepAlive == 0 {
		return
	}
	ticker := time.NewTicker(time.Duration(c.opts.KeepAlive) * time.Second / 2)
	defer ticker.Stop()
	for range ticker.C {
		if _, err := c.conn.Write([]byte{protocol.PINGREQ << 4, 0}); err != nil {
			return
		}
	}
}

func appendUint16(out []byte, v uint16) []byte {
	var buf [2]byte
	binary.BigEndian.PutUint16(buf[:], v)
	return append(out, buf[:]...)
}

func appendString(out []byte, s string) []byte {
	out = appendUint16(out, uint16(len(s)))
	return append(out, []byte(s)...)
}

func appendBinary(out []byte, b []byte) []byte {
	out = appendUint16(out, uint16(len(b)))
	return append(out, b...)
}

func match(filter, topic string) bool {
	ok, _ := protocol.ValidateFilter(filter)
	if !ok {
		return false
	}
	return packetsMatch(filter, topic)
}

func packetsMatch(filter, topic string) bool {
	fp := split(filter)
	tp := split(topic)
	for i, part := range fp {
		if part == "#" {
			return i == len(fp)-1
		}
		if i >= len(tp) {
			return false
		}
		if part != "+" && part != tp[i] {
			return false
		}
	}
	return len(fp) == len(tp)
}

func split(s string) []string {
	var out []string
	start := 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == '/' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	return out
}
