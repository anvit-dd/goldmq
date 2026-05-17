package broker

import (
	"fmt"
	"log"
	"time"

	"github.com/anvit-dd/goldmq/internal/packets"
)

func (b *Broker) HandleSUBSCRIBE(c *Client, fixedHeader byte, payload []byte) (bool, error) {
	c.LastPacket = time.Now()
	subpacket, err := packets.ParseSubscribe(fixedHeader, payload)
	if err != nil {
		return false, err
	}
	log.Printf("Received SUBSCRIBE packet: MessageID=%d, Filters=%+v\n", subpacket.MessageID, subpacket.Filters)
	grantedBytes := make([]byte, 0, len(subpacket.Filters))
	clientID := ""
	if c.Session != nil {
		clientID = c.Session.ClientID
	}
	for _, filter := range subpacket.Filters {
		if !b.authorize(c.Username, "subscribe", filter.TopicName) {
			grantedBytes = append(grantedBytes, 0x80)
			continue
		}
		err = b.subs.Add(filter.TopicName, clientID, filter.RequestedQoS)
		if err != nil {
			grantedBytes = append(grantedBytes, 0x80)
			continue
		}
		grantedBytes = append(grantedBytes, filter.RequestedQoS)
		c.Session.Subscriptions[filter.TopicName] = &SessionSubscription{
			QoS:       filter.RequestedQoS,
			CreatedAt: time.Now(),
		}
		b.metrics.IncSubscriptions()
		b.recordEvent(Event{Type: "subscribe", ClientID: clientID, Topic: filter.TopicName, QoS: filter.RequestedQoS, Time: time.Now()})
		b.deliverRetained(c, filter.TopicName, filter.RequestedQoS)
	}
	_ = b.store.SaveSession(c.Session)
	subackPacket, err := packets.CreateSUBACK(grantedBytes, subpacket)
	if err != nil {
		return false, err
	}
	err = c.Enqueue(subackPacket)
	if err != nil {
		c.Close()
		return false, fmt.Errorf("failed to send SUBACK: %w", err)
	}
	return true, nil
}

func (b *Broker) deliverRetained(c *Client, filter string, requestedQoS byte) {
	b.mu.RLock()
	retained := make([]RetainedMessage, 0, len(b.retained))
	for _, msg := range b.retained {
		retained = append(retained, msg)
	}
	b.mu.RUnlock()
	for _, msg := range retained {
		if !topicMatchesFilter(filter, msg.Topic) {
			continue
		}
		qos := min(requestedQoS, msg.QoS)
		packetID := uint16(0)
		if qos > 0 {
			packetID = c.Session.NextOutboundPacketID()
		}
		pp := packets.PublishPacket{TopicName: msg.Topic, Payload: msg.Payload, QoS: qos, Retain: true}
		encoded, err := pp.EncodePublishPacket(packetID, qos)
		if err != nil {
			continue
		}
		_ = c.Enqueue(encoded)
	}
}
