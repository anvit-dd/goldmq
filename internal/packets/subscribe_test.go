package packets

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func TestParseSubscribe_RejectsInvalidHeaderFlags(t *testing.T) {
	_, err := ParseSubscribe(0x80, []byte{0x00, 0x01})
	if err == nil {
		t.Fatal("expected invalid header flag error")
	}
}

func TestParseSubscribe_RejectsMissingQoSByte(t *testing.T) {
	// msg id + topic string but missing qos
	payload := []byte{0x00, 0x01, 0x00, 0x03, 'a', '/', 'b'}
	_, err := ParseSubscribe(0x82, payload)
	if err == nil {
		t.Fatal("expected missing qos error")
	}
}

func TestParseSubscribe_RejectsInvalidQoSByteHighBits(t *testing.T) {
	payload := []byte{0x00, 0x01, 0x00, 0x03, 'a', '/', 'b', 0xFC}
	_, err := ParseSubscribe(0x82, payload)
	if err == nil {
		t.Fatal("expected invalid qos byte error")
	}
}

func TestParseSubscribe_RejectsInvalidFilter(t *testing.T) {
	// invalid filter: hash not at last level
	payload := []byte{0x00, 0x01, 0x00, 0x05, 'a', '/', '#', '/', 'b', 0x00}
	_, err := ParseSubscribe(0x82, payload)
	if err == nil {
		t.Fatal("expected invalid filter error")
	}
}

func TestParseSubscribe_ParsesSingleFilter(t *testing.T) {
	payload := []byte{0x00, 0x07, 0x00, 0x03, 'a', '/', 'b', 0x01}
	sp, err := ParseSubscribe(0x82, payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if sp.MessageID != 7 {
		t.Fatalf("expected message id 7, got %d", sp.MessageID)
	}
	if len(sp.Filters) != 1 {
		t.Fatalf("expected 1 filter, got %d", len(sp.Filters))
	}
	if sp.Filters[0].TopicName != "a/b" || sp.Filters[0].RequestedQoS != 1 {
		t.Fatalf("unexpected filter: %+v", sp.Filters[0])
	}
}

func TestParseSubscribe_RejectsMissingPacketID(t *testing.T) {
	_, err := ParseSubscribe(0x82, []byte{0x00})
	if err == nil {
		t.Fatal("expected missing packet id error")
	}
}

func TestParseSubscribe_RejectsNoFilters(t *testing.T) {
	_, err := ParseSubscribe(0x82, []byte{0x00, 0x01})
	if err == nil {
		t.Fatal("expected no filters error")
	}
}

func TestCreateSUBACK_ReturnsExpectedPacket(t *testing.T) {
	sp := SubscribePacket{MessageID: 42}
	got, err := CreateSUBACK([]byte{0x00, 0x01}, sp)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []byte{protocol.SUBACK << 4, 0x04, 0x00, 0x2A, 0x00, 0x01}
	if !bytes.Equal(got, want) {
		t.Fatalf("expected %v, got %v", want, got)
	}
}

func TestCreateSUBACK_EncodesMessageIDBigEndian(t *testing.T) {
	sp := SubscribePacket{MessageID: 0x1234}
	got, err := CreateSUBACK([]byte{0x00}, sp)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if binary.BigEndian.Uint16(got[2:4]) != 0x1234 {
		t.Fatalf("expected message id 0x1234, got 0x%04x", binary.BigEndian.Uint16(got[2:4]))
	}
}
