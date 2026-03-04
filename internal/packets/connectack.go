package packets

import (
	"github.com/anvit-dd/goldmq/internal/protocol"
)

const (
	ConnAccepted                  byte = 0x00
	ConnRefusedProtocolVersion    byte = 0x01
	ConnRefusedIdentifierRejected byte = 0x02
	ConnRefusedServerUnavailable  byte = 0x03
	ConnRefusedBadCredentials     byte = 0x04
	ConnRefusedNotAuthorized      byte = 0x05
)

type CONNACKPacket struct {
	SessionPresent bool
	ReturnCode     byte
}

func (c *CONNACKPacket) Encode() ([]byte, error) {
	packet := make([]byte, protocol.ConnackTotalLen)

	packet[0] = protocol.ConnackPacketType
	packet[1] = protocol.ConnackRemainingLen

	if c.SessionPresent {
		packet[2] = 0x01
	} else {
		packet[2] = 0x00
	}
	packet[3] = c.ReturnCode

	return packet, nil
}

func CreateConnACK(sessionPresent bool, returnCode byte) []byte {
	connACKPacket := CONNACKPacket{
		SessionPresent: sessionPresent,
		ReturnCode:     returnCode,
	}
	packet, err := connACKPacket.Encode()
	if err != nil {
		return []byte{0x20, 0x02, 0x00, ConnRefusedServerUnavailable}
	}
	return packet
}
