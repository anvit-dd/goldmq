package broker

import (
	"testing"
	"time"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func TestDISCONNECT(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "disc-client")

	// Wait for RegisterClient to complete in the goroutine
	time.Sleep(50 * time.Millisecond)

	b.mu.RLock()
	_, exists := b.clients["disc-client"]
	b.mu.RUnlock()
	if !exists {
		t.Fatal("client should be registered before disconnect")
	}

	pkt := buildMQTTPacket(protocol.DISCONNECT, 0, nil)
	_, err := clientConn.Write(pkt)
	if err != nil {
		t.Fatalf("failed to write DISCONNECT: %v", err)
	}

	<-done

	b.mu.RLock()
	_, exists = b.clients["disc-client"]
	b.mu.RUnlock()
	if exists {
		t.Error("client should be removed after DISCONNECT")
	}
}
