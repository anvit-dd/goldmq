package broker

import (
	"testing"
	"time"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func TestConnect_Success(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connack := connectClient(t, clientConn, "test-client-1")

	if connack[0] != 0x20 {
		t.Errorf("expected CONNACK type 0x20, got 0x%02x", connack[0])
	}
	if connack[3] != protocol.ConnAccepted {
		t.Errorf("expected ConnAccepted (0x00), got 0x%02x", connack[3])
	}

	// Wait for RegisterClient to complete in the goroutine
	time.Sleep(50 * time.Millisecond)
	b.mu.RLock()
	_, exists := b.clients["test-client-1"]
	b.mu.RUnlock()
	if !exists {
		t.Error("client should be registered in broker")
	}

	clientConn.Close()
	<-done
}

func TestConnect_UnsupportedProtocolVersion(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	payload := buildCONNECTPayloadVersion("test-client", true, 60, 0x05)
	pkt := buildMQTTPacket(protocol.CONNECT, 0, payload)
	_, err := clientConn.Write(pkt)
	if err != nil {
		t.Fatalf("failed to write CONNECT: %v", err)
	}

	connack, _ := readBytesNoFail(clientConn, 4, 2*time.Second)
	if len(connack) >= 4 {
		if connack[3] != protocol.ConnRefusedProtocolVersion {
			t.Errorf("expected ConnRefusedProtocolVersion (0x01), got 0x%02x", connack[3])
		}
	}

	<-done
}

func TestConnect_EmptyClientIDNoCleanSession(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	payload := buildCONNECTPayload("", false, 60)
	pkt := buildMQTTPacket(protocol.CONNECT, 0, payload)
	_, _ = clientConn.Write(pkt)

	connack, _ := readBytesNoFail(clientConn, 4, 2*time.Second)
	if len(connack) >= 4 {
		if connack[3] != protocol.ConnRefusedIdentifierRejected {
			t.Errorf("expected ConnRefusedIdentifierRejected (0x02), got 0x%02x", connack[3])
		}
	}

	<-done
}

func TestConnect_MalformedPayload(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	pkt := buildMQTTPacket(protocol.CONNECT, 0, []byte{0x00, 0x01})
	_, _ = clientConn.Write(pkt)

	connack, _ := readBytesNoFail(clientConn, 4, 2*time.Second)
	if len(connack) >= 4 {
		if connack[3] != protocol.ConnRefusedServerUnavailable {
			t.Errorf("expected ConnRefusedServerUnavailable (0x03), got 0x%02x", connack[3])
		}
	}

	<-done
}

func TestConnect_DuplicateCONNECT(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "dup-client")

	payload := buildCONNECTPayload("dup-client", true, 60)
	pkt := buildMQTTPacket(protocol.CONNECT, 0, payload)
	_, _ = clientConn.Write(pkt)

	// Connection should be closed by broker
	<-done
}

func TestConnect_FirstPacketNotCONNECT(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	pkt := buildMQTTPacket(protocol.PINGREQ, 0, nil)
	_, _ = clientConn.Write(pkt)

	// Connection should be closed
	<-done
}

func TestConnect_Reconnect_ClosesOldConnection(t *testing.T) {
	b := NewBroker()

	clientConn1, done1 := pipeWithBroker(t, b)
	defer clientConn1.Close()
	connectClient(t, clientConn1, "reconnect-client")

	clientConn2, done2 := pipeWithBroker(t, b)
	defer clientConn2.Close()
	connectClient(t, clientConn2, "reconnect-client")

	// First connection should eventually be closed
	<-done1

	// Second connection should still work
	pingPkt := buildMQTTPacket(protocol.PINGREQ, 0, nil)
	_, err := clientConn2.Write(pingPkt)
	if err != nil {
		t.Fatalf("failed to write PINGREQ on reconnected client: %v", err)
	}
	resp := readBytes(t, clientConn2, 2, 2*time.Second)
	if resp[0] != protocol.PINGRESP<<4 {
		t.Errorf("expected PINGRESP, got 0x%02x", resp[0])
	}

	clientConn2.Close()
	<-done2
}
