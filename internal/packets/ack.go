package packets

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func CreatePacketIDPacket(packetType byte, flags byte, packetID uint16) []byte {
	packet := make([]byte, 4)
	packet[0] = packetType<<4 | flags
	packet[1] = 0x02
	binary.BigEndian.PutUint16(packet[2:], packetID)
	return packet
}

func ParsePacketID(payload []byte) (uint16, error) {
	if len(payload) != 2 {
		return 0, fmt.Errorf("packet id payload must be 2 bytes, got %d", len(payload))
	}
	packetID := binary.BigEndian.Uint16(payload)
	if packetID == 0 {
		return 0, errors.New("packet id must be non-zero")
	}
	return packetID, nil
}

func CreatePUBREC(packetID uint16) []byte {
	return CreatePacketIDPacket(protocol.PUBREC, 0x00, packetID)
}

func CreatePUBREL(packetID uint16) []byte {
	return CreatePacketIDPacket(protocol.PUBREL, 0x02, packetID)
}

func CreatePUBCOMP(packetID uint16) []byte {
	return CreatePacketIDPacket(protocol.PUBCOMP, 0x00, packetID)
}

func CreateUNSUBACK(packetID uint16) []byte {
	return CreatePacketIDPacket(protocol.UNSUBACK, 0x00, packetID)
}
