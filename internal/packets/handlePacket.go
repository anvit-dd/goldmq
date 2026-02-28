package packets

//
//import (
//	"fmt"
//	"log"
//	"net"
//
//	"github.com/anvit-dd/goldmq/internal/protocol"
//)
//
//func HandleConnection(conn net.Conn) {
//	for {
//		fixedHeader, payload, err := protocol.ReadPacket(conn)
//		if err != nil {
//			log.Printf("readPacket error: %v", err)
//			return
//		}
//		packetType := fixedHeader >> 4
//		flags := fixedHeader & 0x0F
//		log.Printf("Packet Type: %d, Flags: %d", packetType, flags)
//		switch packetType {
//
//		case protocol.CONNECT: //Connect
//			log.Printf("CONNECT req sent by, %v\n", conn.RemoteAddr())
//			connectPacket, err := ParseCONNECT(payload)
//			if err != nil {
//				log.Printf("Failed to parse CONNECT: %v", err)
//				// Send error CONNACK
//				var returnCode byte
//				if connectPacket.ProtocolVersion != 4 {
//					returnCode = ConnRefusedProtocolVersion
//				} else {
//					returnCode = ConnRefusedServerUnavailable
//				}
//
//				connack := CreateConnACK(false, returnCode)
//				conn.Write(connack)
//				return
//			}
//			fmt.Printf("CONNECT received: %s\n", connectPacket.String())
//			clientID := connectPacket.ClientIdentifier
//			sessionPresent := false // Implement session persistence later
//			connACKPacket := CreateConnACK(sessionPresent, ConnAccepted)
//			_, err = conn.Write(connACKPacket)
//			if err != nil {
//				log.Printf("Failed to send CONNACK: %v", err)
//				return
//			}
//
//			log.Printf("CONNACK sent to %s (ClientID: %s)", conn.RemoteAddr(), clientID)
//
//		case protocol.PUBLISH: //publish
//			log.Printf("PUBLISH req sent by, %v\n", conn.RemoteAddr())
//		// handleConnect(conn, payload)
//
//		case protocol.SUBSCRIBE: // subscribe
//			log.Printf("SUBSCRIBE req sent by, %v\n", conn.RemoteAddr())
//
//		case protocol.UNSUBSCRIBE: //unsub
//			log.Printf("UNSUBSCRIBE req sent by, %v\n", conn.RemoteAddr())
//
//		case protocol.PINGREQ: //pingreq
//			log.Printf("PINREQ req sent by, %v\n", conn.RemoteAddr())
//
//		case protocol.DISCONNECT: //disconnect
//			log.Printf("DISCONNECT req sent by, %v\n", conn.RemoteAddr())
//
//		default:
//			log.Printf("Unknown packet type")
//		}
//
//	}
//}
