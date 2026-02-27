package utils

import (
	"fmt"
	"io"
	"net"
)

func ReadPacket(packet net.Conn) (byte, uint32, []byte, error) {
	firstByte := make([]byte, 1)
	_, err := io.ReadFull(packet, firstByte)
	if err != nil {
		return 0, 0, nil, fmt.Errorf("failed to read packet type: %w", err)
	}
	fixedHeader := firstByte[0]

	remLength, err := readRemainingLength(packet)
	if err != nil {
		return 0, 0, nil, fmt.Errorf("failed to read remaining length: %w", err)
	}

	payLoad := make([]byte, remLength)

	_, err = io.ReadFull(packet, payLoad)
	if err != nil {
		return 0, 0, nil, fmt.Errorf("failed to read remaining length: %w", err)
	}

	return fixedHeader, uint32(remLength), payLoad, nil
}

func readRemainingLength(packet net.Conn) (int, error) {
	multiplier := 1
	value := 0
	for range 4 {
		var buffer [1]byte
		_, err := io.ReadFull(packet, buffer[:])
		if err != nil {
			return 0, err
		}
		encodedByte := int(buffer[0])
		value += (encodedByte & 0x7F) * multiplier
		if (encodedByte & 0x80) == 0 {
			return value, nil
		}
		multiplier *= 128
	}
	return 0, fmt.Errorf("malformed remaining length")
}
