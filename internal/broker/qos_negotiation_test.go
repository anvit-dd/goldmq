package broker

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func TestHandlePUBLISH_ForwardedQoSIsMinPublisherSubscriber(t *testing.T) {
	b := NewBroker()

	subConn, subDone := pipeWithBroker(t, b)
	defer subConn.Close()
	connectClient(t, subConn, "sub-qos")
	subscribeClient(t, subConn, 1, "qos/topic", 1)

	pubConn, pubDone := pipeWithBroker(t, b)
	defer pubConn.Close()
	connectClient(t, pubConn, "pub-qos")

	flags, payload := buildPUBLISHPayload("qos/topic", 1, 77, []byte("hello"))
	pkt := buildMQTTPacket(protocol.PUBLISH, flags, payload)
	_, err := pubConn.Write(pkt)
	if err != nil {
		t.Fatalf("failed to write publish: %v", err)
	}

	header := readBytes(t, subConn, 2, 2*time.Second)
	gotQoS := (header[0] >> 1) & 0x03
	if gotQoS != 1 {
		t.Fatalf("expected forwarded qos=1, got %d", gotQoS)
	}

	remLen := int(header[1])
	body := readBytes(t, subConn, remLen, 2*time.Second)
	topicLen := int(binary.BigEndian.Uint16(body[0:2]))
	offset := 2 + topicLen
	msgID := binary.BigEndian.Uint16(body[offset : offset+2])
	if msgID != 77 {
		t.Fatalf("expected forwarded message id 77, got %d", msgID)
	}

	puback := readBytes(t, pubConn, 4, 2*time.Second)
	if puback[0] != protocol.PUBACK<<4 {
		t.Fatalf("expected PUBACK, got 0x%02x", puback[0])
	}

	pubConn.Close()
	subConn.Close()
	<-pubDone
	<-subDone
}
