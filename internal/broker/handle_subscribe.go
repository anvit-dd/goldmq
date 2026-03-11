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
	}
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
