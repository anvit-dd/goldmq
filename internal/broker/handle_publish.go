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

	if !b.authorize(c.Username, "publish", pp.TopicName) {
		return false, errNotAuthorized
	}

	switch pp.QoS {
	case 0:
		if err := b.routePublish(c, pp); err != nil {
			return false, err
		}
		log.Printf("PUBLISHED MESSAGE topic=%s QoS=%d", pp.TopicName, pp.QoS)
	case 1:
		if err := b.routePublish(c, pp); err != nil {
			return false, err
		}
		pubAck := pp.CreatePUBACK()
		if err := c.Enqueue(pubAck); err != nil {
			return false, fmt.Errorf("error on sending PUBACK: %w", err)
		}
	case 2:
		c.Session.mu.Lock()
		c.Session.InFlightIn[pp.MessageID] = &InFlightIn{
			PacketID:      pp.MessageID,
			MessageStatus: AwaitPUBREL,
			Message:       &pp,
			CreatedAt:     time.Now(),
		}
		c.Session.mu.Unlock()
		_ = b.store.SaveQoSState(QoSState{
			ClientID: c.Session.ClientID, PacketID: pp.MessageID, Direction: "in", State: "sent_pubrec",
			Topic: pp.TopicName, Payload: pp.Payload, QoS: pp.QoS, Retain: pp.Retain, Dup: pp.Dup, CreatedAt: time.Now(), UpdatedAt: time.Now(),
		})
		if err := c.Enqueue(packets.CreatePUBREC(pp.MessageID)); err != nil {
			return false, fmt.Errorf("error on sending PUBREC: %w", err)
		}
	default:
		return false, fmt.Errorf("unsupported QoS %d", pp.QoS)
	}

	b.metrics.IncMessages()
	b.recordEvent(Event{Type: "publish", ClientID: c.Session.ClientID, Topic: pp.TopicName, QoS: pp.QoS, Retain: pp.Retain, Time: time.Now()})
	return true, nil
}

func (b *Broker) routePublish(c *Client, pp packets.PublishPacket) error {
	if pp.Retain {
		b.mu.Lock()
		if len(pp.Payload) == 0 {
			delete(b.retained, pp.TopicName)
			b.persistRetained(RetainedMessage{Topic: pp.TopicName})
		} else {
			msg := RetainedMessage{Topic: pp.TopicName, Payload: append([]byte(nil), pp.Payload...), QoS: pp.QoS, UpdatedAt: time.Now()}
			b.retained[pp.TopicName] = msg
			b.persistRetained(msg)
			b.metrics.RetainedWrites.Add(1)
		}
		b.mu.Unlock()
	}

	matches := b.subs.Match(pp.TopicName)

	log.Printf("PUBLISH topic=%s matches=%d", pp.TopicName, len(matches))

	for clientID, qos := range matches {
		subClient, ok := b.GetConnectedClient(clientID)
		if !ok {
			b.queueOffline(clientID, pp, min(qos, pp.QoS))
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
		if negQoS > 0 {
			status := AwaitPUBACK
			if negQoS == 2 {
				status = AwaitPUBREC
			}
			subClient.Session.mu.Lock()
			subClient.Session.InFlightOut[nextMessageID] = &InFlightOut{
				PacketID: nextMessageID, MessageStatus: status, Message: &pp, QoS: negQoS, CreatedAt: time.Now(),
			}
			subClient.Session.mu.Unlock()
			direction := "qos1out"
			state := "sent_publish"
			if negQoS == 2 {
				direction = "out"
			}
			_ = b.store.SaveQoSState(QoSState{
				ClientID: clientID, PacketID: nextMessageID, Direction: direction, State: state,
				Topic: pp.TopicName, Payload: pp.Payload, QoS: negQoS, Retain: pp.Retain, CreatedAt: time.Now(), UpdatedAt: time.Now(),
			})
		}
		if err := subClient.Enqueue(subpp); err != nil {
			log.Printf(
				"drop publish: client=%s topic=%s qos=%d err=%v",
				clientID,
				pp.TopicName,
				negQoS,
				err,
			)
			b.metrics.IncDropped()
			continue
		}
	}
	return nil
}

func (b *Broker) queueOffline(clientID string, pp packets.PublishPacket, qos byte) {
	if qos == 0 {
		return
	}
	b.mu.RLock()
	session := b.sessions[clientID]
	b.mu.RUnlock()
	if session == nil || session.CleanSession {
		return
	}
	msg := QueuedMessage{
		Seq: session.NextQueueID(), Topic: pp.TopicName, Payload: append([]byte(nil), pp.Payload...),
		QoS: qos, Retain: pp.Retain, CreatedAt: time.Now(),
	}
	session.mu.Lock()
	session.Queue = append(session.Queue, msg)
	session.mu.Unlock()
	_ = b.store.SaveQueue(clientID, msg)
}
