package broker

import (
	"fmt"
	"log"
	"time"

	"github.com/anvit-dd/goldmq/internal/packets"
)

func (b *Broker) HandlePUBLISH(c *Client, fixedHeader byte, payload []byte) (bool, error) {
	c.LastPacket = time.Now()
	pp, err := packets.ParsePublish(fixedHeader, payload)
	if err != nil {
		log.Printf("%v", err)
		return false, err
	}
	if pp.Retain {
		b.mu.Lock()
		if len(pp.Payload) == 0 {
			delete(b.retained, pp.TopicName)
		} else {
			b.retained[pp.TopicName] = pp.Payload
		}
		b.mu.Unlock()
	}

	matches := b.subs.Match(pp.TopicName)

	log.Printf("PUBLISH topic=%s matches=%d", pp.TopicName, len(matches))

	for clientID, qos := range matches {
		subClient, ok := b.GetConnectedClient(clientID)
		if !ok {
			continue
		}
		negQoS := min(qos, pp.QoS)
		// message id 0 for qos0
		nextMessageID := uint16(0)
		if negQoS > 0 {
			nextMessageID = subClient.Session.NextOutboundPacketID()
		}
		subpp, err := pp.EncodePublishPacket(nextMessageID, negQoS)
		if err != nil {
			log.Printf("error: %v", err)
			continue
		}
		if err := subClient.Enqueue(subpp); err != nil {
			log.Printf(
				"drop publish: client=%s topic=%s qos=%d err=%v",
				clientID,
				pp.TopicName,
				negQoS,
				err,
			)
			continue
		}
	}

	switch pp.QoS {
	case 0:
		log.Printf("PUBLISHED MESSAGE topic=%s QoS=%d", pp.TopicName, pp.QoS)
	case 1: //
		pubAck := pp.CreatePUBACK()
		if err := c.Enqueue(pubAck); err != nil {
			return false, fmt.Errorf("error on sending PUBACK: %w", err)
		}
		// todo: handle other qos level
	default:
		return false, fmt.Errorf("unsupported QoS %d", pp.QoS)
	}

	return true, nil
}
