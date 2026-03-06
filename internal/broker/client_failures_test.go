package broker

import (
	"errors"
	"net"
	"testing"
	"time"
)

type writeFailConn struct{}

func (w *writeFailConn) Read(_ []byte) (int, error)         { return 0, errors.New("read not supported") }
func (w *writeFailConn) Write(_ []byte) (int, error)        { return 0, errors.New("forced write failure") }
func (w *writeFailConn) Close() error                       { return nil }
func (w *writeFailConn) LocalAddr() net.Addr                { return dummyAddr("local") }
func (w *writeFailConn) RemoteAddr() net.Addr               { return dummyAddr("remote") }
func (w *writeFailConn) SetDeadline(_ time.Time) error      { return nil }
func (w *writeFailConn) SetReadDeadline(_ time.Time) error  { return nil }
func (w *writeFailConn) SetWriteDeadline(_ time.Time) error { return nil }

type dummyAddr string

func (d dummyAddr) Network() string { return "test" }
func (d dummyAddr) String() string  { return string(d) }

func TestClientEnqueue_ReturnsClosedAfterClose(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	b := NewBroker()
	c := NewClient(serverConn, b)
	c.ID = "c1"
	b.RegisterClient(c)
	c.Close()

	err := c.Enqueue([]byte("x"))
	if err == nil {
		t.Fatal("expected enqueue error for closed client")
	}
}

func TestClientEnqueue_ReturnsQueueFull(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	b := NewBroker()
	b.queueSize = 1
	c := NewClient(serverConn, b)
	if err := c.Enqueue([]byte("one")); err != nil {
		t.Fatalf("unexpected enqueue error: %v", err)
	}
	if err := c.Enqueue([]byte("two")); err == nil {
		t.Fatal("expected queue full error")
	}
}

func TestClientStartWriter_ClosesClientOnWriteFailure(t *testing.T) {
	b := NewBroker()
	c := NewClient(&writeFailConn{}, b)
	c.ID = "writer-fail"
	b.RegisterClient(c)
	c.StartWriter()

	if err := c.Enqueue([]byte("payload")); err != nil {
		t.Fatalf("unexpected enqueue error: %v", err)
	}

	select {
	case <-c.Done:
		// expected
	case <-time.After(1 * time.Second):
		t.Fatal("expected client to close after writer failure")
	}

	if _, ok := b.getClient("writer-fail"); ok {
		t.Fatal("client should be removed from broker after writer failure")
	}
}
