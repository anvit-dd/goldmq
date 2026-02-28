package protocol

const (
	CONNECT     byte = 1
	CONNACK     byte = 2
	PUBLISH     byte = 3
	PUBACK      byte = 4
	PUBREC      byte = 5
	PUBREL      byte = 6
	PUBCOMP     byte = 7
	SUBSCRIBE   byte = 8
	SUBACK      byte = 9
	UNSUBSCRIBE byte = 10
	UNSUBACK    byte = 11
	PINGREQ     byte = 12
	PINGRESP    byte = 13
	DISCONNECT  byte = 14
)

const MaxRemainingLength = 268435455
const MaxUTF8StringLength = 65535

const (
	ConnackPacketType   byte = 0x20 // Fixed header byte 1
	ConnackRemainingLen byte = 0x02 // Fixed header byte 2
	ConnackVarHeaderLen int  = 2    // Variable header length
	ConnackTotalLen     int  = 4    // Total packet size
)

const (
	ConnAccepted                  byte = 0x00
	ConnRefusedProtocolVersion    byte = 0x01
	ConnRefusedIdentifierRejected byte = 0x02
	ConnRefusedServerUnavailable  byte = 0x03
	ConnRefusedBadCredentials     byte = 0x04
	ConnRefusedNotAuthorized      byte = 0x05
)
