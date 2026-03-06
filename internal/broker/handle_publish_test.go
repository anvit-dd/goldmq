package broker

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func TestPUBLISH_QoS0_Success(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "pub-client-0")

	flags, payload := buildPUBLISHPayload("test/topic", 0, 0, []byte("hello"))
	pkt := buildMQTTPacket(protocol.PUBLISH, flags, payload)
	_, err := clientConn.Write(pkt)
	if err != nil {
		t.Fatalf("failed to write PUBLISH: %v", err)
	}

	// QoS 0 → no response expected. Send a PINGREQ to verify connection is still alive.
	pingPkt := buildMQTTPacket(protocol.PINGREQ, 0, nil)
	_, err = clientConn.Write(pingPkt)
	if err != nil {
		t.Fatalf("failed to write PINGREQ: %v", err)
	}

	resp := readBytes(t, clientConn, 2, 2*time.Second)
	if resp[0] != protocol.PINGRESP<<4 {
		t.Errorf("expected PINGRESP after QoS 0 PUBLISH, got 0x%02x", resp[0])
	}

	clientConn.Close()
	<-done
}

func TestPUBLISH_QoS1_PUBACK(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "pub-client-1")

	flags, payload := buildPUBLISHPayload("test/topic", 1, 42, []byte("hello qos1"))
	pkt := buildMQTTPacket(protocol.PUBLISH, flags, payload)
	_, err := clientConn.Write(pkt)
	if err != nil {
		t.Fatalf("failed to write PUBLISH: %v", err)
	}

	puback := readBytes(t, clientConn, 4, 2*time.Second)
	expectedType := protocol.PUBACK<<4 | 0x00
	if puback[0] != expectedType {
		t.Errorf("expected PUBACK type 0x%02x, got 0x%02x", expectedType, puback[0])
	}
	if puback[1] != 0x02 {
		t.Errorf("expected PUBACK remaining length 2, got %d", puback[1])
	}
	mid := binary.BigEndian.Uint16(puback[2:4])
	if mid != 42 {
		t.Errorf("expected PUBACK message ID 42, got %d", mid)
	}

	clientConn.Close()
	<-done
}

func TestPUBLISH_InvalidTopic_Wildcard(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "pub-client-wild")

	flags, payload := buildPUBLISHPayload("test/#", 0, 0, []byte("bad"))
	pkt := buildMQTTPacket(protocol.PUBLISH, flags, payload)
	_, _ = clientConn.Write(pkt)

	// Connection should be closed
	<-done
}

func TestPUBLISH_QoS0_NoWildcardPlus(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "pub-wild-plus")

	flags, payload := buildPUBLISHPayload("test/+/topic", 0, 0, []byte("bad"))
	pkt := buildMQTTPacket(protocol.PUBLISH, flags, payload)
	_, _ = clientConn.Write(pkt)

	// Connection should be closed due to wildcard in topic
	<-done
}

func TestPUBLISH_Retain(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "pub-retain-client")

	flags, payload := buildPUBLISHPayload("retained/topic", 0, 0, []byte("retained msg"))
	flags |= 0x01 // set retain bit
	pkt := buildMQTTPacket(protocol.PUBLISH, flags, payload)
	_, err := clientConn.Write(pkt)
	if err != nil {
		t.Fatalf("failed to write PUBLISH: %v", err)
	}

	// Flush with ping to ensure the publish was processed
	pingPkt := buildMQTTPacket(protocol.PINGREQ, 0, nil)
	_, _ = clientConn.Write(pingPkt)
	readBytes(t, clientConn, 2, 2*time.Second)

	b.mu.RLock()
	msg, exists := b.retained["retained/topic"]
	b.mu.RUnlock()
	if !exists {
		t.Error("retained message should be stored")
	}
	if string(msg) != "retained msg" {
		t.Errorf("retained message mismatch: got %q", string(msg))
	}

	clientConn.Close()
	<-done
}

func TestPUBLISH_RetainClear(t *testing.T) {
	b := NewBroker()
	b.retained["clear/topic"] = []byte("old message")

	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "pub-retain-clear")

	flags, payload := buildPUBLISHPayload("clear/topic", 0, 0, nil)
	flags |= 0x01 // retain
	pkt := buildMQTTPacket(protocol.PUBLISH, flags, payload)
	_, _ = clientConn.Write(pkt)

	// Flush with ping
	pingPkt := buildMQTTPacket(protocol.PINGREQ, 0, nil)
	_, _ = clientConn.Write(pingPkt)
	readBytes(t, clientConn, 2, 2*time.Second)

	b.mu.RLock()
	_, exists := b.retained["clear/topic"]
	b.mu.RUnlock()
	if exists {
		t.Error("retained message should be cleared on empty payload publish")
	}

	clientConn.Close()
	<-done
}

func TestPUBLISH_UnsupportedQoS(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "pub-qos2-client")

	flags, payload := buildPUBLISHPayload("test/qos2", 2, 100, []byte("data"))
	pkt := buildMQTTPacket(protocol.PUBLISH, flags, payload)
	_, _ = clientConn.Write(pkt)

	// Connection should be closed
	<-done
}

func TestPUBLISH_DeliveredToSubscriber(t *testing.T) {
	b := NewBroker()

	// Set up subscriber
	subConn, subDone := pipeWithBroker(t, b)
	defer subConn.Close()
	connectClient(t, subConn, "subscriber")
	subscribeClient(t, subConn, 1, "news/tech", 0)

	// Set up publisher
	pubConn, pubDone := pipeWithBroker(t, b)
	defer pubConn.Close()
	connectClient(t, pubConn, "publisher")

	// Publish to "news/tech"
	flags, payload := buildPUBLISHPayload("news/tech", 0, 0, []byte("breaking news"))
	pkt := buildMQTTPacket(protocol.PUBLISH, flags, payload)
	_, err := pubConn.Write(pkt)
	if err != nil {
		t.Fatalf("failed to write PUBLISH: %v", err)
	}

	// Read forwarded message on subscriber
	topic, msgPayload := readPublishPacket(t, subConn)
	if topic != "news/tech" {
		t.Errorf("expected topic 'news/tech', got %q", topic)
	}
	if msgPayload != "breaking news" {
		t.Errorf("expected payload 'breaking news', got %q", msgPayload)
	}

	pubConn.Close()
	subConn.Close()
	<-pubDone
	<-subDone
}
