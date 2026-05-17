package packets

import (
	"errors"
	"fmt"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

type UnsubscribePacket struct {
	MessageID uint16
	Filters   []string
}

func ParseUnsubscribe(fixedHeader byte, payload []byte) (UnsubscribePacket, error) {
	if fixedHeader&0x0F != 0x02 {
		return UnsubscribePacket{}, errors.New("UNSUBSCRIBE packet flags must be 0010")
	}
	if len(payload) < 2 {
		return UnsubscribePacket{}, errors.New("missing packet id")
	}

	var up UnsubscribePacket
	cnt := 0
	messageID, err := protocol.ReadUint16(payload, &cnt)
	if err != nil {
		return up, err
	}
	if messageID == 0 {
		return up, errors.New("packet id must be non-zero")
	}
	up.MessageID = messageID

	for cnt < len(payload) {
		filter, err := protocol.ReadString(payload, &cnt)
		if err != nil {
			return up, fmt.Errorf("error occurred while parsing: %w", err)
		}
		if ok, err := protocol.ValidateFilter(filter); !ok {
			return up, fmt.Errorf("failed to validate topic filter: %w", err)
		}
		up.Filters = append(up.Filters, filter)
	}
	if len(up.Filters) == 0 {
		return up, errors.New("no filters provided")
	}
	return up, nil
}
