package protocol

import (
	"encoding/binary"
	"fmt"
)

func ReadBinary(payload []byte, cnt *int) ([]byte, error) {
	if *cnt >= len(payload) {
		return nil, fmt.Errorf("missing length field")
	}
	if *cnt+2 > len(payload) {
		return nil, fmt.Errorf("insufficient bytes for length field")
	}

	lenField := int(binary.BigEndian.Uint16(payload[*cnt:]))
	if *cnt+2+lenField > len(payload) {
		return nil, fmt.Errorf("binary length %d exceeds payload (%d bytes remaining)", lenField, len(payload)-*cnt-2)
	}

	*cnt += 2
	binValue := payload[*cnt : *cnt+lenField]
	*cnt += lenField
	return binValue, nil
}

func ReadUint16(payload []byte, cnt *int) (uint16, error) {
	if *cnt+2 > len(payload) {
		return 0, fmt.Errorf("insufficient bytes for uint16")
	}
	value := binary.BigEndian.Uint16(payload[*cnt:])
	*cnt += 2
	return value, nil
}
