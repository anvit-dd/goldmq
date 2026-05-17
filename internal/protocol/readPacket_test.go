package protocol

import "testing"

func TestEncodeRemainingLength(t *testing.T) {
	tests := map[int][]byte{
		0:         {0x00},
		127:       {0x7f},
		128:       {0x80, 0x01},
		321:       {0xc1, 0x02},
		16384:     {0x80, 0x80, 0x01},
		268435455: {0xff, 0xff, 0xff, 0x7f},
	}
	for input, want := range tests {
		got := EncodeRemainingLength(input)
		if len(got) != len(want) {
			t.Fatalf("len mismatch for %d: got %v want %v", input, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("mismatch for %d: got %v want %v", input, got, want)
			}
		}
	}
}

func TestValidateFilter(t *testing.T) {
	valid := []string{"#", "sensors/+/temp", "a/b/#", "/status"}
	for _, filter := range valid {
		if ok, err := ValidateFilter(filter); !ok || err != nil {
			t.Fatalf("expected valid filter %q: %v", filter, err)
		}
	}
	invalid := []string{"", "a/#/b", "sensor+", "a/b#"}
	for _, filter := range invalid {
		if ok, _ := ValidateFilter(filter); ok {
			t.Fatalf("expected invalid filter %q", filter)
		}
	}
}
