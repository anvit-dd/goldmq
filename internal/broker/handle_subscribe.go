package broker

import (
	"fmt"
	"log"

	"github.com/anvit-dd/goldmq/internal/packets"
)

func (b *Broker) HandleSUBSCRIBE(c *Client, fixedHeader byte, payload []byte) (bool, error) {
	b.touchClient(c)
	subpacket, err := packets.ParseSubscribe(fixedHeader, payload)
	if err != nil {
		return false, err
	}
	log.Printf("Received SUBSCRIBE packet: MessageID=%d, Filters=%+v\n", subpacket.MessageID, subpacket.Filters)
	grantedBytes := make([]byte, 0, len(subpacket.Filters))

	for _, filter := range subpacket.Filters {
		err = b.subs.Add(filter.TopicName, c.ID, filter.RequestedQoS)
		if err != nil {
			grantedBytes = append(grantedBytes, 0x80)
			continue
		}
		grantedBytes = append(grantedBytes, filter.RequestedQoS)
	}
	subackPacket, err := packets.CreateSUBACK(grantedBytes, subpacket)
	if err != nil {
		return false, err
	}
	_, err = c.Conn.Write(subackPacket)
	if err != nil {
		c.Close()
		return false, fmt.Errorf("failed to send SUBACK: %w", err)
	}
	return true, nil
}
