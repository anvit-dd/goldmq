package broker

import (
	"errors"
	"log"
	"time"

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
	if cp.ClientIdentifier == "" {
		cp.ClientIdentifier = b.nextAssignedClientID()
	}

	authCode := b.authenticate(cp.Username, cp.Password)
	if authCode != protocol.ConnAccepted {
		connAck := packets.CreateConnACK(false, authCode)
		_, _ = client.Conn.Write(connAck)
		_ = client.Conn.Close()
		return errors.New("authentication failed")
	}
	client.Username = cp.Username

	session, sessionPresent := b.GetOrCreateSession(cp.ClientIdentifier, cp.KeepAlive, cp.CleanSession())
	if cp.HasWill() {
		session.Will = &WillMessage{
			Topic: cp.WillTopic, Payload: append([]byte(nil), cp.WillMessage...), QoS: cp.WillQoS(), Retain: cp.WillRetain(),
		}
	} else {
		session.Will = nil
	}
	b.AttachClient(session, client)

	connAck := packets.CreateConnACK(sessionPresent, protocol.ConnAccepted)

	_, err = client.Conn.Write(connAck)
	if err != nil {
		log.Printf("Failed sending CONNACK: %v", err)
		_ = client.Conn.Close()
		return err
	}
	log.Printf("Client connected: %s (%s)", session.ClientID, client.Conn.RemoteAddr())
	client.LastPacket = time.Now()
	b.metrics.IncConnections()
	b.recordEvent(Event{Type: "connect", ClientID: session.ClientID, Time: time.Now()})
	client.StartWriter()
	b.flushQueue(client)
	return nil
}

func (b *Broker) flushQueue(client *Client) {
	if client == nil || client.Session == nil {
		return
	}
	client.Session.mu.Lock()
	queue := append([]QueuedMessage(nil), client.Session.Queue...)
	client.Session.Queue = nil
	client.Session.mu.Unlock()
	for _, msg := range queue {
		packetID := uint16(0)
		if msg.QoS > 0 {
			packetID = client.Session.NextOutboundPacketID()
		}
		pp := packets.PublishPacket{TopicName: msg.Topic, Payload: msg.Payload, QoS: msg.QoS, Retain: msg.Retain}
		encoded, err := pp.EncodePublishPacket(packetID, msg.QoS)
		if err != nil {
			continue
		}
		if err := client.Enqueue(encoded); err != nil {
			b.metrics.IncDropped()
			continue
		}
		_ = b.store.DeleteQueue(client.Session.ClientID, msg.Seq)
	}
	_ = b.store.SaveSession(client.Session)
}
