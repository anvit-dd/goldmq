package protocol

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
)

func writeToPipe(t *testing.T, data []byte) net.Conn {
	t.Helper()
	server, client := net.Pipe()
	go func() {
		if len(data) > 0 {
			_, _ = client.Write(data)
		}
		_ = client.Close()
	}()
	return server
}

func TestReadString_ValidAndMalformedInputs(t *testing.T) {
	t.Run("reads valid string and advances count", func(t *testing.T) {
		cnt := 0
		got, err := ReadString([]byte{0x00, 0x05, 'h', 'e', 'l', 'l', 'o'}, &cnt)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "hello" {
			t.Fatalf("expected hello, got %q", got)
		}
		if cnt != 7 {
			t.Fatalf("expected count 7, got %d", cnt)
		}
	})

	t.Run("reads zero length string", func(t *testing.T) {
		cnt := 0
		got, err := ReadString([]byte{0x00, 0x00}, &cnt)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "" {
			t.Fatalf("expected empty string, got %q", got)
		}
		if cnt != 2 {
			t.Fatalf("expected count 2, got %d", cnt)
		}
	})

	for name, payload := range map[string][]byte{
		"missing length field":          {},
		"insufficient length bytes":     {0x00},
		"declared length exceeds input": {0x00, 0x03, 'a', 'b'},
		"max length exceeded":           {0xFF, 0xFF, 'x'},
	} {
		t.Run(name, func(t *testing.T) {
			cnt := 0
			_, err := ReadString(payload, &cnt)
			if err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestReadBinary_ValidAndMalformedInputs(t *testing.T) {
	t.Run("reads valid binary and advances count", func(t *testing.T) {
		cnt := 0
		got, err := ReadBinary([]byte{0x00, 0x03, 0xDE, 0xAD, 0xBE}, &cnt)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !bytes.Equal(got, []byte{0xDE, 0xAD, 0xBE}) {
			t.Fatalf("unexpected binary payload: %v", got)
		}
		if cnt != 5 {
			t.Fatalf("expected count 5, got %d", cnt)
		}
	})

	t.Run("reads zero length binary", func(t *testing.T) {
		cnt := 0
		got, err := ReadBinary([]byte{0x00, 0x00}, &cnt)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("expected empty binary, got %v", got)
		}
		if cnt != 2 {
			t.Fatalf("expected count 2, got %d", cnt)
		}
	})

	for name, payload := range map[string][]byte{
		"missing length field":          {},
		"insufficient length bytes":     {0x00},
		"declared length exceeds input": {0x00, 0x03, 0x01},
	} {
		t.Run(name, func(t *testing.T) {
			cnt := 0
			_, err := ReadBinary(payload, &cnt)
			if err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestReadUint16_ValidAndMalformedInputs(t *testing.T) {
	cnt := 0
	got, err := ReadUint16([]byte{0x12, 0x34, 0x99}, &cnt)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != 0x1234 {
		t.Fatalf("expected 0x1234, got 0x%04x", got)
	}
	if cnt != 2 {
		t.Fatalf("expected count 2, got %d", cnt)
	}

	cnt = 0
	_, err = ReadUint16([]byte{0x12}, &cnt)
	if err == nil {
		t.Fatal("expected short payload error")
	}
}

func TestEncodeRemainingLength_BoundaryValues(t *testing.T) {
	tests := map[int][]byte{
		0:         {0x00},
		127:       {0x7F},
		128:       {0x80, 0x01},
		16383:     {0xFF, 0x7F},
		16384:     {0x80, 0x80, 0x01},
		2097151:   {0xFF, 0xFF, 0x7F},
		2097152:   {0x80, 0x80, 0x80, 0x01},
		268435455: {0xFF, 0xFF, 0xFF, 0x7F},
	}

	for length, want := range tests {
		got := EncodeRemainingLength(length)
		if !bytes.Equal(got, want) {
			t.Fatalf("length %d: expected %v, got %v", length, want, got)
		}
	}
}

func TestReadRemainingLength_ValidAndMalformedInputs(t *testing.T) {
	valid := map[string]struct {
		encoded []byte
		want    int
	}{
		"one byte":    {[]byte{0x7F}, 127},
		"two bytes":   {[]byte{0x80, 0x01}, 128},
		"three bytes": {[]byte{0x80, 0x80, 0x01}, 16384},
		"four bytes":  {[]byte{0xFF, 0xFF, 0xFF, 0x7F}, 268435455},
	}

	for name, tc := range valid {
		t.Run(name, func(t *testing.T) {
			server := writeToPipe(t, tc.encoded)
			defer server.Close()
			got, err := readRemainingLength(server)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("expected %d, got %d", tc.want, got)
			}
		})
	}

	t.Run("malformed sequence", func(t *testing.T) {
		server := writeToPipe(t, []byte{0x80, 0x80, 0x80, 0x80})
		defer server.Close()
		_, err := readRemainingLength(server)
		if err == nil {
			t.Fatal("expected malformed remaining length error")
		}
	})

	t.Run("propagates read error", func(t *testing.T) {
		server := writeToPipe(t, nil)
		defer server.Close()
		_, err := readRemainingLength(server)
		if err == nil {
			t.Fatal("expected read error")
		}
		if !errors.Is(err, io.EOF) {
			t.Fatalf("expected EOF, got %v", err)
		}
	})
}

func TestReadPacket_ValidAndMalformedInputs(t *testing.T) {
	t.Run("reads valid packet", func(t *testing.T) {
		payload := []byte("abc")
		packet := append([]byte{0x30}, EncodeRemainingLength(len(payload))...)
		packet = append(packet, payload...)
		server := writeToPipe(t, packet)
		defer server.Close()

		fixedHeader, gotPayload, err := ReadPacket(server)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if fixedHeader != 0x30 {
			t.Fatalf("expected fixed header 0x30, got 0x%02x", fixedHeader)
		}
		if !bytes.Equal(gotPayload, payload) {
			t.Fatalf("expected payload %v, got %v", payload, gotPayload)
		}
	})

	t.Run("missing header", func(t *testing.T) {
		server := writeToPipe(t, nil)
		defer server.Close()
		_, _, err := ReadPacket(server)
		if err == nil {
			t.Fatal("expected packet type read error")
		}
	})

	t.Run("malformed remaining length", func(t *testing.T) {
		server := writeToPipe(t, []byte{0x10, 0x80, 0x80, 0x80, 0x80})
		defer server.Close()
		_, _, err := ReadPacket(server)
		if err == nil {
			t.Fatal("expected malformed remaining length error")
		}
	})

	t.Run("truncated payload", func(t *testing.T) {
		server := writeToPipe(t, []byte{0x10, 0x05, 0xAA, 0xBB})
		defer server.Close()
		_, _, err := ReadPacket(server)
		if err == nil {
			t.Fatal("expected truncated payload error")
		}
	})
}

func TestValidateFilter_ValidAndMalformedInputs(t *testing.T) {
	valid := []string{"+", "#", "sport/+/player1", "sport/#", "a//b", "sport/tennis/player1"}
	for _, filter := range valid {
		ok, err := ValidateFilter(filter)
		if !ok || err != nil {
			t.Fatalf("expected valid filter %q, got err=%v", filter, err)
		}
	}

	invalid := []string{"", "a/#/b", "a+", "a/b#", "home/room+", "#/a"}
	for _, filter := range invalid {
		ok, err := ValidateFilter(filter)
		if ok || err == nil {
			t.Fatalf("expected invalid filter %q", filter)
		}
	}
}
