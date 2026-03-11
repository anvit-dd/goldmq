package broker

import (
	"log"
	"time"

	"github.com/anvit-dd/goldmq/internal/packets"
)

func (b *Broker) HandlePINGREQ(client *Client) {
	client.LastPacket = time.Now()

	clientID := ""
	if client.Session != nil {
		clientID = client.Session.ClientID
	}

	log.Printf("PINGREQ received from client=%s addr=%s",
		clientID,
		client.Conn.RemoteAddr(),
	)

	packet := packets.CreatePINGRESPPacket()

	err := client.Enqueue(packet)
	if err != nil {
		log.Printf("Failed to send PINGRESP to client=%s addr=%s: %v",
			clientID,
			client.Conn.RemoteAddr(),
			err,
		)
		client.Close()
		return
	}

	log.Printf("PINGRESP sent to client=%s addr=%s",
		clientID,
		client.Conn.RemoteAddr(),
	)
}
