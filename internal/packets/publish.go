package packets

import (
	"encoding/binary"
	"errors"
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
		pp.MessageID = messageID
	}

	pp.Payload = payload[cnt:]

	return pp, nil
}

// Only for QoS 1
func (pp *PublishPacket) CreatePUBACK() []byte {
	pubACK := make([]byte, 4)
	pubACK[0] = protocol.PUBACK<<4 | 0x00
	pubACK[1] = 0x02
	binary.BigEndian.PutUint16(pubACK[2:], pp.MessageID)
	return pubACK
}
