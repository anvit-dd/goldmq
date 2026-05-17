package packets

import (
	"fmt"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

type ConnectPacket struct {
	ProtocolName    string
	ProtocolVersion byte
	ConnectFlag     byte

	KeepAlive        uint16
	ClientIdentifier string

	WillTopic   string
	WillMessage []byte

	Username string
	Password []byte
}

func (c *ConnectPacket) WillQoS() byte {
	return c.WillQos()
}

func (c *ConnectPacket) HasUsername() bool {
	return (c.ConnectFlag & 0x80) != 0 //  Check 7th bit
}

func (c *ConnectPacket) HasPassword() bool {
	return (c.ConnectFlag & 0x40) != 0 // Check 6th bit
}

func (c *ConnectPacket) WillRetain() bool {
	return (c.ConnectFlag & 0x20) != 0 // Check 5th bit
}

func (c *ConnectPacket) WillQos() byte {
	return (c.ConnectFlag >> 3) & 0x03 // Check 4th and 3rd bit
}

func (c *ConnectPacket) HasWill() bool {
	return (c.ConnectFlag & 0x04) != 0 // Bit 2
}

func (c *ConnectPacket) CleanSession() bool {
	return (c.ConnectFlag & 0x02) != 0 // Bit 1
}

func (c *ConnectPacket) String() string {
	return fmt.Sprintf("CONNECT{ClientID: %s, CleanSession: %v, KeepAlive: %d, HasWill: %v, Username: %s}",
		c.ClientIdentifier, c.CleanSession(), c.KeepAlive, c.HasWill(), c.Username)
}

func ParseCONNECT(payload []byte) (ConnectPacket, error) {
	var cp ConnectPacket
	cnt := 0

	if len(payload) < 10 {
		return cp, fmt.Errorf("payload too short")
	}

	// Protocol Name
	protocolName, err := protocol.ReadString(payload, &cnt)
	if err != nil {
		return cp, err
	}
	cp.ProtocolName = protocolName

	if cp.ProtocolName != "MQTT" {
		return cp, fmt.Errorf("invalid protocol name")
	}

	// Protocol Version
	if cnt >= len(payload) {
		return cp, fmt.Errorf("missing protocol version")
	}
	cp.ProtocolVersion = payload[cnt]
	cnt++

	// Connect Flags
	if cnt >= len(payload) {
		return cp, fmt.Errorf("missing connect flags")
	}
	cp.ConnectFlag = payload[cnt]
	cnt++

	// Validate flags
	if cp.ConnectFlag&0x01 != 0 {
		return cp, fmt.Errorf("reserved bit must be 0")
	}

	willFlag := cp.ConnectFlag&0x04 != 0
	usernameFlag := cp.ConnectFlag&0x80 != 0
	passwordFlag := cp.ConnectFlag&0x40 != 0

	if passwordFlag && !usernameFlag {
		return cp, fmt.Errorf("password flag requires username flag")
	}

	if !willFlag {
		// Will Retain and Will QoS must be 0 when Will Flag is 0
		if cp.ConnectFlag&0x20 != 0 || (cp.ConnectFlag>>3)&0x03 != 0 {
			return cp, fmt.Errorf("invalid will flags when will flag is 0")
		}
	}
	if willFlag && cp.WillQos() == 3 {
		return cp, fmt.Errorf("invalid will qos")
	}

	// Keep Alive
	keepAlive, err := protocol.ReadUint16(payload, &cnt)
	if err != nil {
		return cp, err
	}
	cp.KeepAlive = keepAlive

	// Client Identifier
	clientID, err := protocol.ReadString(payload, &cnt)
	if err != nil {
		return cp, err
	}

	cp.ClientIdentifier = clientID

	// Will Topic and Message (optional)
	if willFlag {
		willTopic, err := protocol.ReadString(payload, &cnt)
		if err != nil {
			return cp, err
		}
		cp.WillTopic = willTopic

		willMessage, err := protocol.ReadBinary(payload, &cnt)
		if err != nil {
			return cp, err
		}
		cp.WillMessage = willMessage
	}

	// Username (optional)
	if usernameFlag {
		username, err := protocol.ReadString(payload, &cnt)
		if err != nil {
			return cp, err
		}
		cp.Username = username
	}

	// Password (optional)
	if passwordFlag {
		password, err := protocol.ReadBinary(payload, &cnt)
		if err != nil {
			return cp, err
		}
		cp.Password = password
	}

	if cnt != len(payload) {
		return cp, fmt.Errorf("unexpected trailing connect payload bytes")
	}

	return cp, nil
}
