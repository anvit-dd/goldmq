package broker

import (
	"errors"
	"log"

	"github.com/anvit-dd/goldmq/internal/packets"
	"github.com/anvit-dd/goldmq/internal/protocol"
)

func (b *Broker) HandleCONNECT(client *Client, payload []byte) (bool, error) {

	cp, err := packets.ParseCONNECT(payload)
	if err != nil {

		log.Printf("CONNECT parse error: %v", err)

		connAck := packets.CreateConnACK(false, protocol.ConnRefusedServerUnavailable)
		_, errWrite := client.Conn.Write(connAck)
		if errWrite != nil {
			log.Printf("Failed to write CONNACK: %v", errWrite)
		}
		_ = client.Conn.Close()
		return false, err
	}

	log.Printf("CONNECT received: %s", cp.String())

	if cp.ProtocolVersion != 4 {
		connAck := packets.CreateConnACK(false, protocol.ConnRefusedProtocolVersion)
		_, errWrite := client.Conn.Write(connAck)
		if errWrite != nil {
			log.Printf("Failed to write CONNACK: %v", errWrite)
		}
		_ = client.Conn.Close()
		return false, errors.New("unsupported protocol version")
	}

	if cp.ClientIdentifier == "" && !cp.CleanSession() {

		connAck := packets.CreateConnACK(false, protocol.ConnRefusedIdentifierRejected)
		_, errWrite := client.Conn.Write(connAck)
		if errWrite != nil {
			log.Printf("Failed to write CONNACK: %v", errWrite)
		}
		_ = client.Conn.Close()
		return false, errors.New("client identifier rejected")
	}

	client.ID = cp.ClientIdentifier
	client.KeepAlive = cp.KeepAlive

	connAck := packets.CreateConnACK(false, protocol.ConnAccepted)

	_, err = client.Conn.Write(connAck)
	if err != nil {
		log.Printf("Failed sending CONNACK: %v", err)
		_ = client.Conn.Close()
		return false, err
	}
	b.RegisterClient(client)
	log.Printf("Client connected: %s (%s)", client.ID, client.Conn.RemoteAddr())
	client.StartWriter()
	return true, nil
}
