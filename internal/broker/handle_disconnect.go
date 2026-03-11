package broker

import "log"

func (b *Broker) HandleDISCONNECT(c *Client) {
	clientID := ""
	if c.Session != nil {
		clientID = c.Session.ClientID
	}
	log.Printf("Disconnected client=%s addr=%s",
		clientID,
		c.Conn.RemoteAddr(),
	)
	c.Close()
}
