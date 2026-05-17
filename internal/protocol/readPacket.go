package protocol

import (
	"fmt"
	"io"
	"net"
)

func ReadPacket(packet net.Conn) (byte, []byte, error) {
	firstByte := make([]byte, 1)
	_, err := io.ReadFull(packet, firstByte)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to read packet type: %w", err)
	}
	fixedHeader := firstByte[0]

	remLength, err := readRemainingLength(packet)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to read remaining length: %w", err)
	}
	if remLength > MaxRemainingLength {
		return 0, nil, fmt.Errorf("remaining length exceeded max limit: %d", remLength)
	}
	payLoad := make([]byte, remLength)

	_, err = io.ReadFull(packet, payLoad)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to read remaining length: %w", err)
	}

	return fixedHeader, payLoad, nil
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

func EncodeRemainingLength(length int) []byte {
	var encoded []byte
	for {
		digit := length % 128
		length /= 128
		if length > 0 {
			digit |= 0x80
		}
		encoded = append(encoded, byte(digit))
		if length == 0 {
			break
		}
	}
	return encoded
}
