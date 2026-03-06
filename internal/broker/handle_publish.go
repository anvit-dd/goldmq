package broker

import (
	"fmt"
	"log"

	"github.com/anvit-dd/goldmq/internal/packets"
)

func (b *Broker) HandlePUBLISH(c *Client, fixedHeader byte, payload []byte) (bool, error) {
	b.touchClient(c)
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
		subClient, ok := b.getClient(clientID)
		if !ok {
			continue
		}
		negQoS := min(qos, pp.QoS)
		subpp, err := pp.EncodePublishPacket(negQoS)
		if err != nil {
			log.Printf("error: %v", err)
			continue
		}
		if err := subClient.Enqueue(subpp); err != nil {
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
