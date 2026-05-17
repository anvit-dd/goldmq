package broker

import (
	"log"
	"time"
)

func (b *Broker) HandleDISCONNECT(c *Client) {
	clientID := ""
	if c.Session != nil {
		clientID = c.Session.ClientID
	}
	log.Printf("Disconnected client=%s addr=%s",
		clientID,
		c.Conn.RemoteAddr(),
	)
	c.graceful = true
	if c.Session != nil {
		c.Session.Will = nil
	}
	b.recordEvent(Event{Type: "disconnect", ClientID: clientID, Time: time.Now()})
	c.Close()
}
