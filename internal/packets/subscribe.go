package packets

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

type Filter struct {
	TopicName    string
	RequestedQoS byte
}
type SubscribePacket struct {
	MessageID uint16
	Filters   []Filter
}

func ParseSubscribe(fixedHeader byte, payload []byte) (SubscribePacket, error) {
	if fixedHeader&0x0F != 0x02 {
		return SubscribePacket{}, errors.New("SUBSCRIBE packet is incorrect")
	}
	if len(payload) < 2 {
		return SubscribePacket{}, errors.New("missing packet id")
	}

	var sp SubscribePacket
	cnt := 0
	msgID, err := protocol.ReadUint16(payload, &cnt)
	if err != nil {
		return sp, fmt.Errorf("error occurred while parsing: %w", err)
	}
	sp.MessageID = msgID
	if sp.MessageID == 0 {
		return sp, errors.New("packet id must be non-zero")
	}

	for cnt < len(payload) {
		var filter Filter
		topicName, err := protocol.ReadString(payload, &cnt)
		if err != nil {
			return sp, fmt.Errorf("error occurred while parsing: %w", err)
		}
		if cnt >= len(payload) {
			return sp, errors.New("missing qos")
		}
		topicQoS := payload[cnt]
		cnt++
		if topicQoS&0xFC != 0 {
			return sp, fmt.Errorf("invalid qos byte %d", topicQoS)
		}
		if topicQoS > 2 {
			return sp, fmt.Errorf("invalid qos %d", topicQoS)
		}
		if ok, err := protocol.ValidateFilter(topicName); !ok {
			return sp, fmt.Errorf("failed to validate topic name: %w", err)
		}
		filter.TopicName = topicName
		filter.RequestedQoS = topicQoS
		sp.Filters = append(sp.Filters, filter)
	}
	if len(sp.Filters) == 0 {
		return sp, errors.New("no filters provided")
	}
	return sp, nil
}

func CreateSUBACK(grantBytes []byte, sp SubscribePacket) ([]byte, error) {
	if sp.MessageID > 0xFFFF {
		return nil, fmt.Errorf("invalid message id %d", sp.MessageID)
	}
	remainingLength := 2 + len(grantBytes)
	remLengthBytes := protocol.EncodeRemainingLength(remainingLength)
	totalSize := 1 + len(remLengthBytes) + remainingLength
	suback := make([]byte, totalSize)
	cnt := 0
	suback[cnt] = protocol.SUBACK<<4 | 0x00
	cnt++
	copy(suback[cnt:], remLengthBytes)
	cnt += len(remLengthBytes)
	binary.BigEndian.PutUint16(suback[cnt:], sp.MessageID)
	cnt += 2
	copy(suback[cnt:], grantBytes)
	return suback, nil
}
