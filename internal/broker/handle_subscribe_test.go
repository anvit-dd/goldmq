package broker

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func TestSUBSCRIBE_Success(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "sub-client")

	subPayload := buildSUBSCRIBEPayload(1, map[string]byte{"test/topic": 0})
	pkt := buildMQTTPacket(protocol.SUBSCRIBE, 0x02, subPayload)
	_, err := clientConn.Write(pkt)
	if err != nil {
		t.Fatalf("failed to write SUBSCRIBE: %v", err)
	}

	suback := readBytes(t, clientConn, 5, 2*time.Second)
	expectedType := protocol.SUBACK<<4 | 0x00
	if suback[0] != expectedType {
		t.Errorf("expected SUBACK type 0x%02x, got 0x%02x", expectedType, suback[0])
	}
	mid := binary.BigEndian.Uint16(suback[2:4])
	if mid != 1 {
		t.Errorf("expected SUBACK message ID 1, got %d", mid)
	}
	if suback[4] != 0x00 {
		t.Errorf("expected granted QoS 0, got 0x%02x", suback[4])
	}

	clientConn.Close()
	<-done
}

func TestSUBSCRIBE_InvalidFlags(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "sub-badflag-client")

	subPayload := buildSUBSCRIBEPayload(1, map[string]byte{"test/topic": 0})
	pkt := buildMQTTPacket(protocol.SUBSCRIBE, 0x00, subPayload)
	_, _ = clientConn.Write(pkt)

	// Should close connection
	<-done
}

func TestSUBSCRIBE_MultipleFilters(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "sub-multi-client")

	// Build subscribe payload with deterministic filter order
	var subBuf []byte
	mid := make([]byte, 2)
	binary.BigEndian.PutUint16(mid, 10)
	subBuf = append(subBuf, mid...)
	// Filter 1: "a/b" QoS 0
	tLen := make([]byte, 2)
	binary.BigEndian.PutUint16(tLen, 3)
	subBuf = append(subBuf, tLen...)
	subBuf = append(subBuf, []byte("a/b")...)
	subBuf = append(subBuf, 0x00)
	// Filter 2: "c/d" QoS 1
	binary.BigEndian.PutUint16(tLen, 3)
	subBuf = append(subBuf, tLen...)
	subBuf = append(subBuf, []byte("c/d")...)
	subBuf = append(subBuf, 0x01)

	pkt := buildMQTTPacket(protocol.SUBSCRIBE, 0x02, subBuf)
	_, err := clientConn.Write(pkt)
	if err != nil {
		t.Fatalf("failed to write SUBSCRIBE: %v", err)
	}

	// SUBACK: 1 (type) + 1 (rem len) + 2 (msg ID) + 2 (granted QoS) = 6 bytes
	suback := readBytes(t, clientConn, 6, 2*time.Second)
	subackMid := binary.BigEndian.Uint16(suback[2:4])
	if subackMid != 10 {
		t.Errorf("expected message ID 10, got %d", subackMid)
	}
	if suback[4] != 0x00 {
		t.Errorf("expected granted QoS 0 for filter 1, got 0x%02x", suback[4])
	}
	if suback[5] != 0x01 {
		t.Errorf("expected granted QoS 1 for filter 2, got 0x%02x", suback[5])
	}

	clientConn.Close()
	<-done
}

func TestSUBSCRIBE_WildcardPlus(t *testing.T) {
	b := NewBroker()
	clientConn, done := pipeWithBroker(t, b)
	defer clientConn.Close()

	connectClient(t, clientConn, "sub-wild-client")
	subscribeClient(t, clientConn, 5, "sensor/+/temperature", 0)

	// Publish from another client
	pubConn, pubDone := pipeWithBroker(t, b)
	defer pubConn.Close()
	connectClient(t, pubConn, "pub-sensor")

	flags, payload := buildPUBLISHPayload("sensor/living-room/temperature", 0, 0, []byte("22.5"))
	pubPkt := buildMQTTPacket(protocol.PUBLISH, flags, payload)
	_, _ = pubConn.Write(pubPkt)

	// Subscriber should receive the message
	topic, recvPayload := readPublishPacket(t, clientConn)
	if topic != "sensor/living-room/temperature" {
		t.Errorf("expected topic 'sensor/living-room/temperature', got %q", topic)
	}
	if recvPayload != "22.5" {
		t.Errorf("expected payload '22.5', got %q", recvPayload)
	}

	pubConn.Close()
	clientConn.Close()
	<-pubDone
	<-done
}

func TestSUBSCRIBE_WildcardHash(t *testing.T) {
	b := NewBroker()

	subConn, subDone := pipeWithBroker(t, b)
	defer subConn.Close()
	connectClient(t, subConn, "sub-hash-client")
	subscribeClient(t, subConn, 7, "home/#", 0)

	pubConn, pubDone := pipeWithBroker(t, b)
	defer pubConn.Close()
	connectClient(t, pubConn, "pub-hash-client")

	flags, payload := buildPUBLISHPayload("home/kitchen/light", 0, 0, []byte("on"))
	pubPkt := buildMQTTPacket(protocol.PUBLISH, flags, payload)
	_, _ = pubConn.Write(pubPkt)

	topic, _ := readPublishPacket(t, subConn)
	if topic != "home/kitchen/light" {
		t.Errorf("expected topic 'home/kitchen/light', got %q", topic)
	}

	pubConn.Close()
	subConn.Close()
	<-pubDone
	<-subDone
}
