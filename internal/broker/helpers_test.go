package broker

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

// buildMQTTPacket wraps a variable-header+payload in a fixed header with
// the given packet type nibble and flags nibble.
func buildMQTTPacket(packetType, flags byte, payload []byte) []byte {
	fixedByte := packetType<<4 | flags&0x0F
	remLen := protocol.EncodeRemainingLength(len(payload))
	pkt := []byte{fixedByte}
	pkt = append(pkt, remLen...)
	pkt = append(pkt, payload...)
	return pkt
}

// buildCONNECTPayload builds a minimal MQTT 3.1.1 CONNECT variable-header+payload.
func buildCONNECTPayload(clientID string, cleanSession bool, keepAlive uint16) []byte {
	var buf []byte
	// Protocol Name "MQTT"
	buf = append(buf, 0x00, 0x04)
	buf = append(buf, []byte("MQTT")...)
	// Protocol Version 4 (3.1.1)
	buf = append(buf, 0x04)
	// Connect Flags
	flags := byte(0)
	if cleanSession {
		flags |= 0x02
	}
	buf = append(buf, flags)
	// Keep Alive
	ka := make([]byte, 2)
	binary.BigEndian.PutUint16(ka, keepAlive)
	buf = append(buf, ka...)
	// Client Identifier
	idLen := make([]byte, 2)
	binary.BigEndian.PutUint16(idLen, uint16(len(clientID)))
	buf = append(buf, idLen...)
	buf = append(buf, []byte(clientID)...)
	return buf
}

// buildCONNECTPayloadVersion builds a CONNECT payload with a specified protocol version.
func buildCONNECTPayloadVersion(clientID string, cleanSession bool, keepAlive uint16, version byte) []byte {
	var buf []byte
	buf = append(buf, 0x00, 0x04)
	buf = append(buf, []byte("MQTT")...)
	buf = append(buf, version)
	flags := byte(0)
	if cleanSession {
		flags |= 0x02
	}
	buf = append(buf, flags)
	ka := make([]byte, 2)
	binary.BigEndian.PutUint16(ka, keepAlive)
	buf = append(buf, ka...)
	idLen := make([]byte, 2)
	binary.BigEndian.PutUint16(idLen, uint16(len(clientID)))
	buf = append(buf, idLen...)
	buf = append(buf, []byte(clientID)...)
	return buf
}

// buildPUBLISHPayload builds a PUBLISH variable-header+payload.
func buildPUBLISHPayload(topic string, qos byte, messageID uint16, message []byte) (byte, []byte) {
	flags := qos << 1
	var buf []byte
	// Topic Name
	tLen := make([]byte, 2)
	binary.BigEndian.PutUint16(tLen, uint16(len(topic)))
	buf = append(buf, tLen...)
	buf = append(buf, []byte(topic)...)
	// Message ID (only for QoS > 0)
	if qos > 0 {
		mid := make([]byte, 2)
		binary.BigEndian.PutUint16(mid, messageID)
		buf = append(buf, mid...)
	}
	buf = append(buf, message...)
	return flags, buf
}

// buildSUBSCRIBEPayload builds a SUBSCRIBE variable-header+payload.
func buildSUBSCRIBEPayload(messageID uint16, filters map[string]byte) []byte {
	var buf []byte
	mid := make([]byte, 2)
	binary.BigEndian.PutUint16(mid, messageID)
	buf = append(buf, mid...)
	for topic, qos := range filters {
		tLen := make([]byte, 2)
		binary.BigEndian.PutUint16(tLen, uint16(len(topic)))
		buf = append(buf, tLen...)
		buf = append(buf, []byte(topic)...)
		buf = append(buf, qos)
	}
	return buf
}

// connectClient sends a CONNECT packet through the server-side conn and reads
// the CONNACK from it. Returns the CONNACK bytes.
func connectClient(t *testing.T, clientConn net.Conn, clientID string) []byte {
	t.Helper()
	payload := buildCONNECTPayload(clientID, true, 60)
	pkt := buildMQTTPacket(protocol.CONNECT, 0, payload)
	_, err := clientConn.Write(pkt)
	if err != nil {
		t.Fatalf("failed to write CONNECT: %v", err)
	}
	return readBytes(t, clientConn, 4, 2*time.Second)
}

// readBytes reads exactly n bytes from conn within the timeout.
func readBytes(t *testing.T, conn net.Conn, n int, timeout time.Duration) []byte {
	t.Helper()
	buf := make([]byte, n)
	_ = conn.SetReadDeadline(time.Now().Add(timeout))
	_, err := io.ReadFull(conn, buf)
	if err != nil {
		t.Fatalf("readBytes: %v", err)
	}
	_ = conn.SetReadDeadline(time.Time{})
	return buf
}

// readBytesNoFail reads up to n bytes; returns what was read without failing.
func readBytesNoFail(conn net.Conn, n int, timeout time.Duration) ([]byte, error) {
	buf := make([]byte, n)
	_ = conn.SetReadDeadline(time.Now().Add(timeout))
	read, err := io.ReadFull(conn, buf)
	_ = conn.SetReadDeadline(time.Time{})
	return buf[:read], err
}

// pipeWithBroker creates a net.Pipe, starts HandleConnection on the server
// side, and returns the client side + a done channel that closes when HandleConnection exits.
func pipeWithBroker(t *testing.T, b *Broker) (clientConn net.Conn, done chan struct{}) {
	t.Helper()
	serverConn, clientConn := net.Pipe()
	done = make(chan struct{})
	go func() {
		b.HandleConnection(serverConn)
		close(done)
	}()
	return clientConn, done
}

// subscribeClient sends a SUBSCRIBE packet for a single topic and reads the SUBACK.
func subscribeClient(t *testing.T, conn net.Conn, messageID uint16, topic string, qos byte) []byte {
	t.Helper()
	var buf []byte
	mid := make([]byte, 2)
	binary.BigEndian.PutUint16(mid, messageID)
	buf = append(buf, mid...)
	tLen := make([]byte, 2)
	binary.BigEndian.PutUint16(tLen, uint16(len(topic)))
	buf = append(buf, tLen...)
	buf = append(buf, []byte(topic)...)
	buf = append(buf, qos)

	pkt := buildMQTTPacket(protocol.SUBSCRIBE, 0x02, buf)
	_, err := conn.Write(pkt)
	if err != nil {
		t.Fatalf("failed to write SUBSCRIBE: %v", err)
	}
	// SUBACK: 1 (type) + 1 (rem len) + 2 (msg ID) + 1 (granted QoS) = 5 bytes
	return readBytes(t, conn, 5, 2*time.Second)
}

// readPublishPacket reads a forwarded PUBLISH packet from conn and returns
// the topic and payload strings.
func readPublishPacket(t *testing.T, conn net.Conn) (topic string, payload string) {
	t.Helper()
	header := readBytes(t, conn, 2, 2*time.Second)
	if header[0]>>4 != protocol.PUBLISH {
		t.Fatalf("expected PUBLISH packet, got type %d", header[0]>>4)
	}
	remLen := int(header[1])
	body := readBytes(t, conn, remLen, 2*time.Second)
	topicLen := binary.BigEndian.Uint16(body[0:2])
	topic = string(body[2 : 2+topicLen])
	payload = string(body[2+topicLen:])
	return topic, payload
}
