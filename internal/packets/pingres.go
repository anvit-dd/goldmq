package packets

import "github.com/anvit-dd/goldmq/internal/protocol"

func CreatePINGRESPPacket() []byte {
	pingResBytes := make([]byte, 2)
	pingResBytes[0] = protocol.PINGRESP<<4 | 0x00
	pingResBytes[1] = 0x00
	return pingResBytes
}
