package protocol

import (
	"encoding/binary"
	"fmt"
)

func ReadString(payload []byte, cnt *int) (string, error) {
	if *cnt+2 > len(payload) {
		return "", fmt.Errorf("error: malformed protocol name")
	}

	NameLength := int(binary.BigEndian.Uint16(payload[*cnt:]))
	if *cnt+NameLength > len(payload) {
		return "", fmt.Errorf("error: malformed protocol name")
	}
	*cnt += 2
	if *cnt+NameLength > len(payload) {
		return "", fmt.Errorf("error: malformed packet")
	}
	strValue := string(payload[*cnt : *cnt+NameLength])
	*cnt += NameLength
	return strValue, nil
}
