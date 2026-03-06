package broker

import (
	"testing"
	"time"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func TestPINGREQ_Success(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "ping-client")

	pkt := buildMQTTPacket(protocol.PINGREQ, 0, nil)
	_, err := clientConn.Write(pkt)
	if err != nil {
		t.Fatalf("failed to write PINGREQ: %v", err)
	}

	resp := readBytes(t, clientConn, 2, 2*time.Second)
	expectedType := protocol.PINGRESP<<4 | 0x00
	if resp[0] != expectedType {
		t.Errorf("expected PINGRESP type 0x%02x, got 0x%02x", expectedType, resp[0])
	}
	if resp[1] != 0x00 {
		t.Errorf("expected PINGRESP remaining length 0, got %d", resp[1])
	}

	clientConn.Close()
	<-done
}

func TestPINGREQ_MultiplePings(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "multi-ping-client")

	for i := 0; i < 3; i++ {
		pkt := buildMQTTPacket(protocol.PINGREQ, 0, nil)
		_, err := clientConn.Write(pkt)
		if err != nil {
			t.Fatalf("PINGREQ %d write failed: %v", i, err)
		}

		resp := readBytes(t, clientConn, 2, 2*time.Second)
		if resp[0] != protocol.PINGRESP<<4 {
			t.Errorf("ping %d: expected PINGRESP, got 0x%02x", i, resp[0])
		}
	}

	clientConn.Close()
	<-done
}
