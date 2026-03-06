package broker

import (
	"sync"
	"testing"
	"time"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func TestConnection_ClosedByClient(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)

	connectClient(t, clientConn, "close-client")

	// Wait for RegisterClient to complete in the goroutine
	time.Sleep(50 * time.Millisecond)

	b.mu.RLock()
	_, exists := b.clients["close-client"]
	b.mu.RUnlock()
	if !exists {
		t.Fatal("client should be registered")
	}

	// Close connection from client side (simulating TCP close)
	clientConn.Close()

	// HandleConnection should exit
	<-done

	b.mu.RLock()
	_, exists = b.clients["close-client"]
	b.mu.RUnlock()
	if exists {
		t.Error("client should be removed after connection close")
	}
}

func TestConnection_UnsupportedPacketType(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "unsup-client")

	// Send reserved packet type 15
	pkt := buildMQTTPacket(15, 0, nil)
	_, _ = clientConn.Write(pkt)

	// Connection should be closed
	<-done
}

func TestConnection_ConcurrentClients(t *testing.T) {
	b := NewBroker()
	numClients := 10
	var wg sync.WaitGroup

	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			clientConn, done := pipeWithBroker(t, b)
			defer clientConn.Close()

			clientID := "concurrent-" + string(rune('A'+id))
			connectClient(t, clientConn, clientID)

			pingPkt := buildMQTTPacket(protocol.PINGREQ, 0, nil)
			_, _ = clientConn.Write(pingPkt)
			readBytes(t, clientConn, 2, 2*time.Second)

			discPkt := buildMQTTPacket(protocol.DISCONNECT, 0, nil)
			_, _ = clientConn.Write(discPkt)
			<-done
		}(i)
	}

	wg.Wait()

	b.mu.RLock()
	remaining := len(b.clients)
	b.mu.RUnlock()
	if remaining != 0 {
		t.Errorf("expected 0 clients after all disconnected, got %d", remaining)
	}
}
