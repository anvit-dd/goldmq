package protocol

import (
	"encoding/binary"
	"fmt"
)

func ReadBinary(payload []byte, cnt *int) ([]byte, error) {
	if *cnt+2 > len(payload) {
		return []byte{}, fmt.Errorf("error: malformed protocol name")
	}

	NameLength := int(binary.BigEndian.Uint16(payload[*cnt:]))
	if *cnt+NameLength > len(payload) {
		return []byte{}, fmt.Errorf("error: malformed protocol name")
	}
	*cnt += 2
	if *cnt+NameLength > len(payload) {
		return []byte{}, fmt.Errorf("error: malformed packet")
	}
	binValue := payload[*cnt : *cnt+NameLength]
	*cnt += NameLength
	return binValue, nil
}
