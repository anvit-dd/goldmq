package broker

import (
	"log"

	"github.com/anvit-dd/goldmq/internal/packets"
	"github.com/anvit-dd/goldmq/internal/protocol"
)

func (b *Broker) HandleCONNECT(client *Client, payload []byte) {

	cp, err := packets.ParseCONNECT(payload)
	if err != nil {

		log.Printf("CONNECT parse error: %v", err)

		connAck := packets.CreateConnACK(false, protocol.ConnRefusedServerUnavailable)
		client.Conn.Write(connAck)
		client.Conn.Close()
		return
	}

	log.Printf("CONNECT received: %s", cp.String())

	if cp.ClientIdentifier == "" && !cp.CleanSession() {

		connAck := packets.CreateConnACK(false, protocol.ConnRefusedIdentifierRejected)
		client.Conn.Write(connAck)
		client.Conn.Close()
		return
	}

	client.ID = cp.ClientIdentifier
	client.KeepAlive = cp.KeepAlive

	b.RegisterClient(client)

	connAck := packets.CreateConnACK(false, protocol.ConnAccepted)

	_, err = client.Conn.Write(connAck)
	if err != nil {
		log.Printf("Failed sending CONNACK: %v", err)
		client.Conn.Close()
		return
	}
	log.Printf("Client connected: %s (%s)", client.ID, client.Conn.RemoteAddr())
}
