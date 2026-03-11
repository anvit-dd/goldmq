package broker

import (
	"errors"
	"log"

	"github.com/anvit-dd/goldmq/internal/packets"
	"github.com/anvit-dd/goldmq/internal/protocol"
)

func (b *Broker) HandleCONNECT(client *Client, payload []byte) error {

	cp, err := packets.ParseCONNECT(payload)
	if err != nil {

		log.Printf("CONNECT parse error: %v", err)

		connAck := packets.CreateConnACK(false, protocol.ConnRefusedServerUnavailable)
		_, errWrite := client.Conn.Write(connAck)
		if errWrite != nil {
			log.Printf("Failed to write CONNACK: %v", errWrite)
		}
		_ = client.Conn.Close()
		return err
	}

	log.Printf("CONNECT received: %s", cp.String())

	if cp.ProtocolVersion != 4 {
		connAck := packets.CreateConnACK(false, protocol.ConnRefusedProtocolVersion)
		_, errWrite := client.Conn.Write(connAck)
		if errWrite != nil {
			log.Printf("Failed to write CONNACK: %v", errWrite)
		}
		_ = client.Conn.Close()
		return errors.New("unsupported protocol version")
	}

	if cp.ClientIdentifier == "" && !cp.CleanSession() {

		connAck := packets.CreateConnACK(false, protocol.ConnRefusedIdentifierRejected)
		_, errWrite := client.Conn.Write(connAck)
		if errWrite != nil {
			log.Printf("Failed to write CONNACK: %v", errWrite)
		}
		_ = client.Conn.Close()
		return errors.New("client identifier rejected")
	}

	session, sessionPresent := b.GetOrCreateSession(cp.ClientIdentifier, cp.KeepAlive, cp.CleanSession())
	b.AttachClient(session, client)

	connAck := packets.CreateConnACK(sessionPresent, protocol.ConnAccepted)

	_, err = client.Conn.Write(connAck)
	if err != nil {
		log.Printf("Failed sending CONNACK: %v", err)
		_ = client.Conn.Close()
		return err
	}
	log.Printf("Client connected: %s (%s)", session.ClientID, client.Conn.RemoteAddr())
	client.StartWriter()
	return nil
}
