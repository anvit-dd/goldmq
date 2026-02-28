package packets

import (
	"fmt"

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

func (c *CONNACKPacket) Validate() (bool, error) {
	if c.ReturnCode > ConnRefusedNotAuthorized { // Validate if return code exceeds the max error code
		return false, fmt.Errorf("invalid return code: %d", c.ReturnCode)
	}

	// Session code must be false when connection is refused
	if c.ReturnCode != ConnAccepted && c.SessionPresent {
		return false, fmt.Errorf("session present must be false when connection refused")
	}
	return true, nil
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
