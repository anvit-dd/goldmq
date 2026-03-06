package broker

import (
	"net"
	"testing"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func TestHandlePINGREQ_ClosesClientWhenEnqueueFails(t *testing.T) {
	b := NewBroker()
	b.queueSize = 1
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	c := NewClient(serverConn, b)
	c.ID = "ping-fail"
	b.RegisterClient(c)
	c.SendQ <- []byte("full") // force enqueue failure

	b.HandlePINGREQ(c)

	select {
	case <-c.Done:
		// expected
	default:
		t.Fatal("client should be closed when ping enqueue fails")
	}
}

func TestHandleSUBSCRIBE_ReturnsErrorWhenSubackEnqueueFails(t *testing.T) {
	b := NewBroker()
	b.queueSize = 1
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	c := NewClient(serverConn, b)
	c.ID = "sub-fail"
	b.RegisterClient(c)
	c.SendQ <- []byte("full") // force enqueue failure

	payload := buildSUBSCRIBEPayload(7, map[string]byte{"a/b": 0})
	ok, err := b.HandleSUBSCRIBE(c, protocol.SUBSCRIBE<<4|0x02, payload)
	if ok || err == nil {
		t.Fatal("expected HandleSUBSCRIBE to fail when suback enqueue fails")
	}

	select {
	case <-c.Done:
		// expected
	default:
		t.Fatal("client should be closed on suback enqueue failure")
	}
}

func TestHandlePUBLISH_ReturnsErrorWhenPUBACKEnqueueFails(t *testing.T) {
	b := NewBroker()
	b.queueSize = 1
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	c := NewClient(serverConn, b)
	c.ID = "puback-fail"
	b.RegisterClient(c)
	c.SendQ <- []byte("full") // force enqueue failure for PUBACK

	flags, payload := buildPUBLISHPayload("a/b", 1, 42, []byte("msg"))
	ok, err := b.HandlePUBLISH(c, protocol.PUBLISH<<4|flags, payload)
	if ok || err == nil {
		t.Fatal("expected publish to fail when PUBACK enqueue fails")
	}
}

func TestHandlePUBLISH_ContinuesWhenSubscriberEnqueueFails(t *testing.T) {
	b := NewBroker()
	b.queueSize = 1

	subServer, subClient := net.Pipe()
	defer subServer.Close()
	defer subClient.Close()
	sub := NewClient(subServer, b)
	sub.ID = "sub1"
	b.RegisterClient(sub)
	sub.SendQ <- []byte("full") // subscriber enqueue will fail
	if err := b.subs.Add("topic/1", sub.ID, 1); err != nil {
		t.Fatalf("failed to add subscription: %v", err)
	}

	pubServer, pubClient := net.Pipe()
	defer pubServer.Close()
	defer pubClient.Close()
	pub := NewClient(pubServer, b)
	pub.ID = "pub1"
	b.RegisterClient(pub)

	flags, payload := buildPUBLISHPayload("topic/1", 0, 0, []byte("hello"))
	ok, err := b.HandlePUBLISH(pub, protocol.PUBLISH<<4|flags, payload)
	if !ok || err != nil {
		t.Fatalf("expected publish to succeed despite subscriber enqueue failure, ok=%v err=%v", ok, err)
	}
}
