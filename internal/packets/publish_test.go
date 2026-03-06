package packets

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func TestParsePublish_RejectsQoS3(t *testing.T) {
	_, err := ParsePublish(0x3<<4|0x06, []byte{0x00, 0x01, 'a'}) // QoS 3
	if err == nil {
		t.Fatal("expected qos error")
	}
}

func TestParsePublish_RejectsDupWithQoS0(t *testing.T) {
	payload := []byte{0x00, 0x01, 'a', 'x'}
	_, err := ParsePublish(0x3<<4|0x08, payload) // dup=1, qos=0
	if err == nil {
		t.Fatal("expected DUP/QoS0 error")
	}
}

func TestParsePublish_RejectsWildcardTopic(t *testing.T) {
	payload := []byte{0x00, 0x06, 'a', '/', '#', '/', 'b', 'x'}
	_, err := ParsePublish(0x3<<4, payload)
	if err == nil {
		t.Fatal("expected wildcard topic error")
	}
}

func TestEncodePublishPacket_RejectsInvalidSubQoS(t *testing.T) {
	pp := PublishPacket{TopicName: "a/b", Payload: []byte("x")}
	_, err := pp.EncodePublishPacket(3)
	if err == nil {
		t.Fatal("expected invalid sub qos error")
	}
}

func TestEncodePublishPacket_RejectsMissingMessageIDForQoS1(t *testing.T) {
	pp := PublishPacket{TopicName: "a/b", Payload: []byte("x"), MessageID: 0}
	_, err := pp.EncodePublishPacket(1)
	if err == nil {
		t.Fatal("expected missing message id error")
	}
}

func TestParsePublish_ParsesQoS0Packet(t *testing.T) {
	payload := []byte{0x00, 0x03, 'a', '/', 'b', 'x', 'y'}
	pp, err := ParsePublish(protocol.PUBLISH<<4|0x01, payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if pp.TopicName != "a/b" {
		t.Fatalf("expected topic a/b, got %q", pp.TopicName)
	}
	if !pp.Retain {
		t.Fatal("expected retain flag to be set")
	}
	if pp.QoS != 0 || pp.Dup {
		t.Fatalf("unexpected flags: qos=%d dup=%v", pp.QoS, pp.Dup)
	}
	if !bytes.Equal(pp.Payload, []byte("xy")) {
		t.Fatalf("unexpected payload: %q", string(pp.Payload))
	}
}

func TestParsePublish_ParsesQoS1Packet(t *testing.T) {
	payload := []byte{0x00, 0x03, 'a', '/', 'b', 0x00, 0x2A, 'm', '1'}
	pp, err := ParsePublish(protocol.PUBLISH<<4|0x0A, payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if pp.MessageID != 42 {
		t.Fatalf("expected message id 42, got %d", pp.MessageID)
	}
	if pp.QoS != 1 || !pp.Dup {
		t.Fatalf("unexpected flags: qos=%d dup=%v", pp.QoS, pp.Dup)
	}
	if string(pp.Payload) != "m1" {
		t.Fatalf("unexpected payload: %q", string(pp.Payload))
	}
}

func TestEncodePublishPacket_EncodesQoS0Packet(t *testing.T) {
	pp := PublishPacket{TopicName: "a/b", Payload: []byte("hi"), Retain: true}
	got, err := pp.EncodePublishPacket(0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []byte{protocol.PUBLISH<<4 | 0x01, 0x07, 0x00, 0x03, 'a', '/', 'b', 'h', 'i'}
	if !bytes.Equal(got, want) {
		t.Fatalf("expected %v, got %v", want, got)
	}
}

func TestEncodePublishPacket_EncodesQoS1PacketWithMessageID(t *testing.T) {
	pp := PublishPacket{TopicName: "a/b", Payload: []byte("hi"), MessageID: 42, Dup: true}
	got, err := pp.EncodePublishPacket(1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got[0] != protocol.PUBLISH<<4|0x0A {
		t.Fatalf("unexpected fixed header: 0x%02x", got[0])
	}
	if got[1] != 0x09 {
		t.Fatalf("unexpected remaining length: %d", got[1])
	}
	msgIDOffset := 2 + 2 + len(pp.TopicName)
	if binary.BigEndian.Uint16(got[msgIDOffset:msgIDOffset+2]) != 42 {
		t.Fatalf("expected message id 42, got %d", binary.BigEndian.Uint16(got[msgIDOffset:msgIDOffset+2]))
	}
}

func TestEncodePublishPacket_RejectsEmptyTopic(t *testing.T) {
	pp := PublishPacket{Payload: []byte("x")}
	_, err := pp.EncodePublishPacket(0)
	if err == nil {
		t.Fatal("expected empty topic error")
	}
}

func TestEncodePublishPacket_RejectsTopicTooLong(t *testing.T) {
	pp := PublishPacket{TopicName: strings.Repeat("a", protocol.MaxUTF8StringLength+1), Payload: []byte("x")}
	_, err := pp.EncodePublishPacket(0)
	if err == nil {
		t.Fatal("expected topic too long error")
	}
}

func TestCreatePUBACK_ReturnsExpectedPacket(t *testing.T) {
	pp := PublishPacket{MessageID: 42}
	got := pp.CreatePUBACK()
	want := []byte{protocol.PUBACK << 4, 0x02, 0x00, 0x2A}
	if !bytes.Equal(got, want) {
		t.Fatalf("expected %v, got %v", want, got)
	}
}
