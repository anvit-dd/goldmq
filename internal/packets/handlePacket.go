package packets

import (
	"log"
	"net"

	"github.com/anvit-dd/goldmq/internal/utils"
)

func HandleConnection(conn net.Conn) {
	defer conn.Close()
	for {
		fixedHeader, _, _, err := utils.ReadPacket(conn)
		if err != nil {
			log.Printf("readPacket error: %v", err)
			return
		}
		packetType := fixedHeader >> 4
		flags := fixedHeader & 0x0F
		log.Printf("Packet Type: %d, Flags: %d", packetType, flags)
		switch packetType {

		case 1: //Connect
			log.Printf("CONNECT req sent by, %v\n", conn.RemoteAddr())

		case 3: //publish
			log.Printf("PUBLISH req sent by, %v\n", conn.RemoteAddr())
		// handleConnect(conn, payload)

		case 8: // subscribe
			log.Printf("SUBSCRIBE req sent by, %v\n", conn.RemoteAddr())

		case 10: //unsub
			log.Printf("UNSUBSCRIBE req sent by, %v\n", conn.RemoteAddr())

		case 12: //pingreq
			log.Printf("PINREQ req sent by, %v\n", conn.RemoteAddr())

		case 13: //disconnect
			log.Printf("DISCONNECT req sent by, %v\n", conn.RemoteAddr())

		default:
			log.Printf("Unknown packet type")
		}

	}
}
