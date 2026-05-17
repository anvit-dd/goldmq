package broker

import (
	"fmt"
	"time"

	"github.com/anvit-dd/goldmq/internal/packets"
)

func (b *Broker) HandleUNSUBSCRIBE(c *Client, fixedHeader byte, payload []byte) (bool, error) {
	c.LastPacket = time.Now()
	up, err := packets.ParseUnsubscribe(fixedHeader, payload)
	if err != nil {
		return false, err
	}
	clientID := ""
	if c.Session != nil {
		clientID = c.Session.ClientID
	}
	for _, filter := range up.Filters {
		b.subs.Remove(filter, clientID)
		if c.Session != nil {
			delete(c.Session.Subscriptions, filter)
		}
		b.recordEvent(Event{Type: "unsubscribe", ClientID: clientID, Topic: filter, Time: time.Now()})
	}
	if c.Session != nil {
		_ = b.store.SaveSession(c.Session)
	}
	if err := c.Enqueue(packets.CreateUNSUBACK(up.MessageID)); err != nil {
		return false, fmt.Errorf("failed to send UNSUBACK: %w", err)
	}
	return true, nil
}
