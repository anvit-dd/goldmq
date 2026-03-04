package protocol

import (
	"encoding/binary"
	"fmt"
)

func ReadString(payload []byte, cnt *int) (string, error) {
	if *cnt >= len(payload) {
		return "", fmt.Errorf("missing length field")
	}
	if *cnt+2 > len(payload) {
		return "", fmt.Errorf("insufficient bytes for length field")
	}

	lenField := int(binary.BigEndian.Uint16(payload[*cnt:]))
	if lenField > MaxUTF8StringLength {
		return "", fmt.Errorf("string length %d exceeds max allowed %d", lenField, MaxUTF8StringLength)
	}
	if *cnt+2+lenField > len(payload) {
		return "", fmt.Errorf("string length %d exceeds payload (%d bytes remaining)", lenField, len(payload)-*cnt-2)
	}

	*cnt += 2
	strValue := string(payload[*cnt : *cnt+lenField])
	*cnt += lenField
	return strValue, nil
}
