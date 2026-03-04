package broker

import (
	"log"

	"github.com/anvit-dd/goldmq/internal/packets"
)

func (b *Broker) HandlePINGREQ(client *Client) {
	b.touchClient(client)

	log.Printf("PINGREQ received from client=%s addr=%s",
		client.ID,
		client.Conn.RemoteAddr(),
	)

	packet := packets.CreatePINGRESPPacket()

	_, err := client.Conn.Write(packet)
	if err != nil {
		log.Printf("Failed to send PINGRESP to client=%s addr=%s: %v",
			client.ID,
			client.Conn.RemoteAddr(),
			err,
		)
		client.Close()
		return
	}

	log.Printf("PINGRESP sent to client=%s addr=%s",
		client.ID,
		client.Conn.RemoteAddr(),
	)
}
