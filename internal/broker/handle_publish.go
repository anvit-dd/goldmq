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
		log.Printf(err.Error())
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
	switch pp.QoS {
	case 0:
		log.Printf("%s", pp.Payload)
		//
		return true, nil
	case 1: //
		pubAck := pp.CreatePUBACK()
		if _, err := c.Conn.Write(pubAck); err != nil {
			return false, fmt.Errorf("send PUBACK: %w", err)
		}
		return true, nil
	default:
		return false, fmt.Errorf("unsupported QoS %d", pp.QoS)
	}
}
