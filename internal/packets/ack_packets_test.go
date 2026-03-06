package packets

import (
	"bytes"
	"testing"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func TestCreateConnACK_SessionPresentFalse(t *testing.T) {
	got := CreateConnACK(false, protocol.ConnAccepted)
	want := []byte{0x20, 0x02, 0x00, 0x00}
	if !bytes.Equal(got, want) {
		t.Fatalf("expected %v, got %v", want, got)
	}
}

func TestCreateConnACK_SessionPresentTrue(t *testing.T) {
	got := CreateConnACK(true, protocol.ConnRefusedProtocolVersion)
	want := []byte{0x20, 0x02, 0x01, 0x01}
	if !bytes.Equal(got, want) {
		t.Fatalf("expected %v, got %v", want, got)
	}
}

func TestCreatePINGRESPPacket_ReturnsExpectedPacket(t *testing.T) {
	got := CreatePINGRESPPacket()
	want := []byte{protocol.PINGRESP << 4, 0x00}
	if !bytes.Equal(got, want) {
		t.Fatalf("expected %v, got %v", want, got)
	}
}
