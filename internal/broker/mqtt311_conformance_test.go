package broker

import (
	"encoding/binary"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func mqtt311String(s string) []byte {
	out := make([]byte, 2+len(s))
	binary.BigEndian.PutUint16(out, uint16(len(s)))
	copy(out[2:], s)
	return out
}

func connectPayload(clientID string, cleanSession bool) []byte {
	flags := byte(0)
	if cleanSession {
		flags = 0x02
	}
	payload := append([]byte{}, mqtt311String("MQTT")...)
	payload = append(payload, 0x04, flags, 0x00, 0x3c)
	payload = append(payload, mqtt311String(clientID)...)
	return payload
}

func readConnACK(t *testing.T, conn net.Conn) []byte {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 4)
	if _, err := conn.Read(buf); err != nil {
		t.Fatalf("read connack: %v", err)
	}
	return buf
}

func TestMQTT311CleanSessionStartsFreshAndClearsStoredState(t *testing.T) {
	b := NewBroker()
	session, present := b.GetOrCreateSession("client-a", 60, false)
	if present {
		t.Fatal("new persistent session reported present")
	}
	session.Subscriptions["sensors/#"] = &SessionSubscription{QoS: 1, CreatedAt: time.Now()}
	if err := b.subs.Add("sensors/#", "client-a", 1); err != nil {
		t.Fatal(err)
	}

	fresh, present := b.GetOrCreateSession("client-a", 30, true)
	if present {
		t.Fatal("clean session must not report previous session present")
	}
	if fresh == session {
		t.Fatal("clean session reused old session")
	}
	if len(fresh.Subscriptions) != 0 {
		t.Fatalf("clean session kept subscriptions: %+v", fresh.Subscriptions)
	}
	if matches := b.subs.Match("sensors/kitchen"); len(matches) != 0 {
		t.Fatalf("clean session left topic registry state: %+v", matches)
	}
}

func TestMQTT311PersistentSessionReportsSessionPresent(t *testing.T) {
	b := NewBroker()
	if _, present := b.GetOrCreateSession("client-a", 60, false); present {
		t.Fatal("first persistent session reported present")
	}
	if _, present := b.GetOrCreateSession("client-a", 60, false); !present {
		t.Fatal("existing persistent session did not report present")
	}
}

func TestMQTT311EmptyClientIDWithCleanSessionGetsAssignedID(t *testing.T) {
	b := NewBroker()
	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	client := NewClient(serverConn, b)
	errCh := make(chan error, 1)
	go func() {
		errCh <- b.HandleCONNECT(client, connectPayload("", true))
	}()

	connack := readConnACK(t, clientConn)
	if connack[0] != protocol.CONNACK<<4 || connack[3] != protocol.ConnAccepted {
		t.Fatalf("unexpected connack: %x", connack)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	if client.Session == nil {
		t.Fatal("client session not attached")
	}
	if !strings.HasPrefix(client.Session.ClientID, "goldmq-auto-") {
		t.Fatalf("client id not assigned: %q", client.Session.ClientID)
	}
	client.Close()
}

func TestMQTT311EmptyClientIDWithoutCleanSessionRejected(t *testing.T) {
	b := NewBroker()
	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	client := NewClient(serverConn, b)
	errCh := make(chan error, 1)
	go func() {
		errCh <- b.HandleCONNECT(client, connectPayload("", false))
	}()

	connack := readConnACK(t, clientConn)
	if connack[3] != protocol.ConnRefusedIdentifierRejected {
		t.Fatalf("unexpected connack: %x", connack)
	}
	if err := <-errCh; err == nil {
		t.Fatal("expected rejected client id error")
	}
}

func TestMQTT311FixedHeaderFlags(t *testing.T) {
	valid := map[byte]byte{
		protocol.PUBREL:      0x02,
		protocol.SUBSCRIBE:   0x02,
		protocol.UNSUBSCRIBE: 0x02,
		protocol.PINGREQ:     0x00,
	}
	for packetType, flags := range valid {
		if err := validateFixedHeader(packetType, packetType<<4|flags); err != nil {
			t.Fatalf("valid packet type %d rejected: %v", packetType, err)
		}
	}

	invalid := map[byte]byte{
		protocol.PUBREL:      0x00,
		protocol.SUBSCRIBE:   0x00,
		protocol.UNSUBSCRIBE: 0x00,
		protocol.PINGREQ:     0x01,
		protocol.PUBLISH:     0x06,
		0x00:                 0x00,
		0x0f:                 0x00,
	}
	for packetType, flags := range invalid {
		if err := validateFixedHeader(packetType, packetType<<4|flags); err == nil {
			t.Fatalf("invalid packet type %d flags %x accepted", packetType, flags)
		}
	}
}

func TestMQTT311QoS2InboundPublishCompletesOnPUBREL(t *testing.T) {
	b := NewBroker()
	publisherSession, _ := b.GetOrCreateSession("publisher", 60, false)
	publisher := NewClient(nilConn{}, b)
	publisher.Session = publisherSession

	subscriberSession, _ := b.GetOrCreateSession("subscriber", 60, false)
	subscriber := NewClient(nilConn{}, b)
	b.AttachClient(subscriberSession, subscriber)
	if err := b.subs.Add("sensors/#", "subscriber", 2); err != nil {
		t.Fatal(err)
	}

	payload := append([]byte{}, mqtt311String("sensors/kitchen")...)
	payload = append(payload, 0x00, 0x07)
	payload = append(payload, []byte("temp=24")...)
	if ok, err := b.HandlePUBLISH(publisher, protocol.PUBLISH<<4|0x04, payload); err != nil || !ok {
		t.Fatalf("publish failed: ok=%v err=%v", ok, err)
	}

	pubrec := <-publisher.SendQ
	if pubrec[0] != protocol.PUBREC<<4 || binary.BigEndian.Uint16(pubrec[2:]) != 7 {
		t.Fatalf("bad pubrec: %x", pubrec)
	}
	if len(subscriber.SendQ) != 0 {
		t.Fatal("qos2 publish routed before PUBREL")
	}

	if err := b.HandlePUBREL(publisher, protocol.PUBREL<<4|0x02, []byte{0x00, 0x07}); err != nil {
		t.Fatalf("pubrel failed: %v", err)
	}
	pubcomp := <-publisher.SendQ
	if pubcomp[0] != protocol.PUBCOMP<<4 || binary.BigEndian.Uint16(pubcomp[2:]) != 7 {
		t.Fatalf("bad pubcomp: %x", pubcomp)
	}
	delivered := <-subscriber.SendQ
	if delivered[0]>>4 != protocol.PUBLISH || ((delivered[0]>>1)&0x03) != 2 {
		t.Fatalf("subscriber did not receive qos2 publish: %x", delivered)
	}
}

type nilConn struct{}

func (nilConn) Read([]byte) (int, error)         { return 0, net.ErrClosed }
func (nilConn) Write(p []byte) (int, error)      { return len(p), nil }
func (nilConn) Close() error                     { return nil }
func (nilConn) LocalAddr() net.Addr              { return nil }
func (nilConn) RemoteAddr() net.Addr             { return nil }
func (nilConn) SetDeadline(time.Time) error      { return nil }
func (nilConn) SetReadDeadline(time.Time) error  { return nil }
func (nilConn) SetWriteDeadline(time.Time) error { return nil }
