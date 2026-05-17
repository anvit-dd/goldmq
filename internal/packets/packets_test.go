package packets

import (
	"encoding/binary"
	"testing"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func mqttString(s string) []byte {
	out := make([]byte, 2+len(s))
	binary.BigEndian.PutUint16(out, uint16(len(s)))
	copy(out[2:], s)
	return out
}

func mqttBinary(b []byte) []byte {
	out := make([]byte, 2+len(b))
	binary.BigEndian.PutUint16(out, uint16(len(b)))
	copy(out[2:], b)
	return out
}

func TestParseSubscribeRejectsZeroPacketID(t *testing.T) {
	payload := []byte{0, 0, 0, 1, 'a', 0}
	if _, err := ParseSubscribe(protocol.SUBSCRIBE<<4|0x02, payload); err == nil {
		t.Fatal("expected zero packet id error")
	}
}

func TestParseUnsubscribe(t *testing.T) {
	payload := []byte{0, 7, 0, 3, 'a', '/', '#'}
	up, err := ParseUnsubscribe(protocol.UNSUBSCRIBE<<4|0x02, payload)
	if err != nil {
		t.Fatal(err)
	}
	if up.MessageID != 7 || len(up.Filters) != 1 || up.Filters[0] != "a/#" {
		t.Fatalf("unexpected packet: %+v", up)
	}
}

func TestPublishQoSRequiresPacketID(t *testing.T) {
	var payload []byte
	payload = append(payload, 0, 1, 'a')
	payload = append(payload, 0, 0)
	payload = append(payload, 'x')
	if _, err := ParsePublish(protocol.PUBLISH<<4|0x02, payload); err == nil {
		t.Fatal("expected zero packet id error")
	}
}

func TestPacketIDRoundTrip(t *testing.T) {
	packet := CreatePUBREL(42)
	if packet[0] != protocol.PUBREL<<4|0x02 {
		t.Fatalf("bad fixed header: %x", packet[0])
	}
	if got := binary.BigEndian.Uint16(packet[2:]); got != 42 {
		t.Fatalf("got %d", got)
	}
}

func TestMQTT311ConnectFlagValidation(t *testing.T) {
	tests := map[string]byte{
		"reserved bit":                    0x01,
		"password without username":       0x40,
		"will retain without will flag":   0x20,
		"will qos without will flag":      0x08,
		"reserved will qos with will set": 0x1e,
	}
	for name, flags := range tests {
		payload := append([]byte{}, mqttString("MQTT")...)
		payload = append(payload, 0x04, flags, 0x00, 0x3c)
		payload = append(payload, mqttString("client-a")...)
		if flags&0x04 != 0 {
			payload = append(payload, mqttString("will/topic")...)
			payload = append(payload, mqttBinary([]byte("will"))...)
		}
		if _, err := ParseCONNECT(payload); err == nil {
			t.Fatalf("%s: expected validation error", name)
		}
	}
}

func TestMQTT311ConnectRejectsTrailingPayload(t *testing.T) {
	payload := append([]byte{}, mqttString("MQTT")...)
	payload = append(payload, 0x04, 0x02, 0x00, 0x3c)
	payload = append(payload, mqttString("client-a")...)
	payload = append(payload, 0x00)
	if _, err := ParseCONNECT(payload); err == nil {
		t.Fatal("expected trailing payload error")
	}
}

func TestMQTT311SubscribeQoSValidation(t *testing.T) {
	payload := []byte{0, 7}
	payload = append(payload, mqttString("sensors/#")...)
	payload = append(payload, 0x03)
	if _, err := ParseSubscribe(protocol.SUBSCRIBE<<4|0x02, payload); err == nil {
		t.Fatal("expected invalid requested qos error")
	}
}

func TestMQTT311PublishRejectsReservedQoS(t *testing.T) {
	payload := append([]byte{}, mqttString("a/b")...)
	payload = append(payload, 0, 7, 'x')
	if _, err := ParsePublish(protocol.PUBLISH<<4|0x06, payload); err == nil {
		t.Fatal("expected reserved qos error")
	}
}
