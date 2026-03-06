package packets

import (
	"encoding/binary"
	"testing"
)

func appendMQTTString(dst []byte, s string) []byte {
	buf := make([]byte, 2)
	binary.BigEndian.PutUint16(buf, uint16(len(s)))
	dst = append(dst, buf...)
	dst = append(dst, []byte(s)...)
	return dst
}

func appendMQTTBinary(dst []byte, b []byte) []byte {
	buf := make([]byte, 2)
	binary.BigEndian.PutUint16(buf, uint16(len(b)))
	dst = append(dst, buf...)
	dst = append(dst, b...)
	return dst
}

func buildConnectPayload(flags byte) []byte {
	var p []byte
	p = appendMQTTString(p, "MQTT")
	p = append(p, 0x04) // protocol version
	p = append(p, flags)
	ka := make([]byte, 2)
	binary.BigEndian.PutUint16(ka, 30)
	p = append(p, ka...)
	p = appendMQTTString(p, "cid")
	return p
}

func TestParseCONNECT_RejectsReservedFlagBit(t *testing.T) {
	_, err := ParseCONNECT(buildConnectPayload(0x01))
	if err == nil {
		t.Fatal("expected error for reserved bit")
	}
}

func TestParseCONNECT_RejectsPasswordWithoutUsername(t *testing.T) {
	// password flag (0x40) without username flag (0x80)
	_, err := ParseCONNECT(buildConnectPayload(0x40))
	if err == nil {
		t.Fatal("expected error for password without username")
	}
}

func TestParseCONNECT_RejectsWillBitsWithoutWillFlag(t *testing.T) {
	// Will flag unset, but Will QoS bits set
	_, err := ParseCONNECT(buildConnectPayload(0x08))
	if err == nil {
		t.Fatal("expected error for invalid will bits")
	}
}

func TestParseCONNECT_ParsesWillUsernamePassword(t *testing.T) {
	flags := byte(0x04 | 0x20 | 0x80 | 0x40 | 0x02) // will + will retain + username + password + clean session
	var p []byte
	p = appendMQTTString(p, "MQTT")
	p = append(p, 0x04)
	p = append(p, flags)
	ka := make([]byte, 2)
	binary.BigEndian.PutUint16(ka, 45)
	p = append(p, ka...)
	p = appendMQTTString(p, "client-1")
	p = appendMQTTString(p, "will/topic")
	p = appendMQTTBinary(p, []byte("bye"))
	p = appendMQTTString(p, "user")
	p = appendMQTTBinary(p, []byte("secret"))

	cp, err := ParseCONNECT(p)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cp.ClientIdentifier != "client-1" {
		t.Fatalf("unexpected client id: %s", cp.ClientIdentifier)
	}
	if cp.WillTopic != "will/topic" || string(cp.WillMessage) != "bye" {
		t.Fatalf("unexpected will payload: topic=%q msg=%q", cp.WillTopic, string(cp.WillMessage))
	}
	if cp.Username != "user" || string(cp.Password) != "secret" {
		t.Fatalf("unexpected user/pass: user=%q pass=%q", cp.Username, string(cp.Password))
	}
}

func TestParseCONNECT_ParsesMinimalValidPacket(t *testing.T) {
	cp, err := ParseCONNECT(buildConnectPayload(0x02)) // clean session
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cp.ProtocolName != "MQTT" {
		t.Fatalf("expected protocol MQTT, got %q", cp.ProtocolName)
	}
	if cp.ProtocolVersion != 0x04 {
		t.Fatalf("expected protocol version 4, got %d", cp.ProtocolVersion)
	}
	if cp.KeepAlive != 30 {
		t.Fatalf("expected keepalive 30, got %d", cp.KeepAlive)
	}
	if cp.ClientIdentifier != "cid" {
		t.Fatalf("expected client id cid, got %q", cp.ClientIdentifier)
	}
	if !cp.CleanSession() {
		t.Fatal("expected clean session flag to be set")
	}
}

func TestParseCONNECT_RejectsShortPayload(t *testing.T) {
	_, err := ParseCONNECT([]byte{0x00, 0x01})
	if err == nil {
		t.Fatal("expected short payload error")
	}
}

func TestParseCONNECT_RejectsInvalidProtocolName(t *testing.T) {
	payload := buildConnectPayload(0x02)
	payload[2] = 'N'
	_, err := ParseCONNECT(payload)
	if err == nil {
		t.Fatal("expected invalid protocol name error")
	}
}
