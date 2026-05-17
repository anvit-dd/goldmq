package broker

import (
	"fmt"
	"time"

	"github.com/anvit-dd/goldmq/internal/packets"
)

func (b *Broker) HandlePUBACK(c *Client, payload []byte) error {
	packetID, err := packets.ParsePacketID(payload)
	if err != nil {
		return err
	}
	c.LastPacket = time.Now()
	c.Session.mu.Lock()
	delete(c.Session.InFlightOut, packetID)
	c.Session.mu.Unlock()
	_ = b.store.DeleteQoSState("qos1out", c.Session.ClientID, packetID)
	return nil
}

func (b *Broker) HandlePUBREC(c *Client, payload []byte) error {
	packetID, err := packets.ParsePacketID(payload)
	if err != nil {
		return err
	}
	c.LastPacket = time.Now()
	var state QoSState
	c.Session.mu.Lock()
	if inflight := c.Session.InFlightOut[packetID]; inflight != nil {
		inflight.MessageStatus = AwaitPUBCOMP
		state = QoSState{
			ClientID: c.Session.ClientID, PacketID: packetID, Direction: "out", State: "sent_pubrel",
			Topic: inflight.Message.TopicName, Payload: inflight.Message.Payload, QoS: inflight.QoS,
			Retain: inflight.Message.Retain, UpdatedAt: time.Now(),
		}
	}
	c.Session.mu.Unlock()
	if state.ClientID != "" {
		_ = b.store.SaveQoSState(state)
	}
	return c.Enqueue(packets.CreatePUBREL(packetID))
}

func (b *Broker) HandlePUBREL(c *Client, fixedHeader byte, payload []byte) error {
	if fixedHeader&0x0F != 0x02 {
		return fmt.Errorf("PUBREL flags must be 0010")
	}
	packetID, err := packets.ParsePacketID(payload)
	if err != nil {
		return err
	}
	c.LastPacket = time.Now()
	c.Session.mu.Lock()
	inflight := c.Session.InFlightIn[packetID]
	delete(c.Session.InFlightIn, packetID)
	c.Session.mu.Unlock()
	if inflight != nil && inflight.Message != nil {
		_ = b.routePublish(c, *inflight.Message)
	}
	_ = b.store.DeleteQoSState("in", c.Session.ClientID, packetID)
	return c.Enqueue(packets.CreatePUBCOMP(packetID))
}

func (b *Broker) HandlePUBCOMP(c *Client, payload []byte) error {
	packetID, err := packets.ParsePacketID(payload)
	if err != nil {
		return err
	}
	c.LastPacket = time.Now()
	c.Session.mu.Lock()
	delete(c.Session.InFlightOut, packetID)
	c.Session.mu.Unlock()
	_ = b.store.DeleteQoSState("out", c.Session.ClientID, packetID)
	return nil
}
