package broker

import "log"

func (b *Broker) HandleDISCONNECT(c *Client) {
	log.Printf("Disconnected client=%s addr=%s",
		c.ID,
		c.Conn.RemoteAddr(),
	)
	c.Close()
}
