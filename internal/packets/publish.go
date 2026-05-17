package packets

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"strings"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

type PublishPacket struct {
	MessageID uint16
	TopicName string
	Dup       bool
	QoS       byte
	Retain    bool
	Payload   []byte
}

func ParsePublish(fixedHeader byte, payload []byte) (PublishPacket, error) {
	var pp PublishPacket

	// Extract flags from Fixed Header
	pp.Dup = fixedHeader&0x08 != 0
	pp.QoS = (fixedHeader >> 1) & 0x03
	pp.Retain = fixedHeader&0x01 != 0

	if int(pp.QoS) > 2 {
		return pp, errors.New("QoS level is exceeding 2")
	}
	if pp.QoS == 3 {
		return pp, errors.New("QoS level is reserved")
	}

	if pp.Dup && pp.QoS == 0 {
		return pp, errors.New("DUP must be 0 for QoS 0")
	}

	// Extract Topic name and Message ID from Variable Header (payload)
	cnt := 0

	topicName, err := protocol.ReadString(payload, &cnt)
	if err != nil {
		log.Println("invalid topic name")
		return pp, err
	}
	pp.TopicName = topicName

	if strings.Contains(pp.TopicName, "+") || strings.Contains(pp.TopicName, "#") {
		return pp, errors.New("topic name must not contain wildcard characters")
	}

	if pp.QoS > 0 {
		messageID, err := protocol.ReadUint16(payload, &cnt)
		if err != nil {
			return pp, err
		}
		if messageID == 0 {
			return pp, errors.New("packet id must be non-zero")
		}
		pp.MessageID = messageID
	}

	pp.Payload = payload[cnt:]

	return pp, nil
}

func (pp *PublishPacket) EncodePublishPacket(nextMsgID uint16, subQos byte) ([]byte, error) {
	return pp.EncodePublishPacketWithDup(nextMsgID, subQos, pp.Dup)
}

func (pp *PublishPacket) EncodePublishPacketWithDup(nextMsgID uint16, subQos byte, dup bool) ([]byte, error) {
	if subQos > 2 {
		return nil, fmt.Errorf("invalid qos %d", subQos)
	}
	if len(pp.TopicName) == 0 {
		return nil, fmt.Errorf("topic name is empty")
	}
	if len(pp.TopicName) > protocol.MaxUTF8StringLength {
		return nil, fmt.Errorf("topic name too long: %d", len(pp.TopicName))
	}
	if subQos > 0 && pp.MessageID == 0 {
		return nil, fmt.Errorf("missing message id for qos %d", subQos)
	}

	var subpp []byte
	varHeader := make([]byte, 2+len(pp.TopicName))
	binary.BigEndian.PutUint16(varHeader[0:2], uint16(len(pp.TopicName)))
	copy(varHeader[2:], pp.TopicName)

	if subQos > 0 {
		messageID := make([]byte, 2)
		binary.BigEndian.PutUint16(messageID, nextMsgID)
		varHeader = append(varHeader, messageID...)
	}

	remLength := len(varHeader) + len(pp.Payload)
	if remLength > protocol.MaxRemainingLength {
		return nil, fmt.Errorf("remaining length too large: %d", remLength)
	}

	encodedRemLength := protocol.EncodeRemainingLength(remLength)

	dupFlag := byte(0)
	if dup {
		dupFlag = 1
	}
	retainFlag := byte(0)
	if pp.Retain {
		retainFlag = 1
	}
	fixedHeader := protocol.PUBLISH<<4 | dupFlag<<3 | subQos<<1 | retainFlag
	subpp = append(subpp, fixedHeader)
	subpp = append(subpp, encodedRemLength...)
	subpp = append(subpp, varHeader...)
	subpp = append(subpp, pp.Payload...)
	return subpp, nil
}

// Only for QoS 1
func (pp *PublishPacket) CreatePUBACK() []byte {
	return CreatePacketIDPacket(protocol.PUBACK, 0x00, pp.MessageID)
}
