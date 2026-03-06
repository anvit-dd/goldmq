package broker

import (
	"errors"
	"io"
	"log"
	"net"
	"syscall"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func (b *Broker) HandleConnection(conn net.Conn) {
	client := NewClient(conn, b)
	connected := false
	for {
		fixedHeader, payload, err := protocol.ReadPacket(client.Conn)
		if err != nil {
			if errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) {
				if connected {
					b.RemoveClient(client)
				}
				return
			}
			log.Println(err)
			if connected {
				b.RemoveClient(client)
			}
			return
		}

		packetType := fixedHeader >> 4

		if !connected && packetType != protocol.CONNECT {
			log.Printf("protocol violation: first packet must be CONNECT, got %d", packetType)
			_ = client.Conn.Close()
			return
		}
		if connected && packetType == protocol.CONNECT {
			log.Printf("protocol violation: duplicate CONNECT")
			_ = client.Conn.Close()
			if connected {
				b.RemoveClient(client)
			}
			return
		}

		log.Printf("Raw header byte: %08b", fixedHeader)
		log.Printf("Packet type: %d", packetType)
		switch packetType {
		case protocol.CONNECT:
			_, err := b.HandleCONNECT(client, payload)
			if err != nil {
				if errors.Is(err, net.ErrClosed) ||
					errors.Is(err, io.EOF) ||
					errors.Is(err, syscall.ECONNRESET) {
					if connected {
						b.RemoveClient(client)
					}
					return
				}
				log.Println(err)
				if connected {
					b.RemoveClient(client)
				}
				return
			}
			connected = true
		case protocol.PINGREQ:
			b.HandlePINGREQ(client)
		case protocol.PUBLISH:
			ok, err := b.HandlePUBLISH(client, fixedHeader, payload)
			if err != nil || !ok {
				if err != nil {
					log.Printf("PUBLISH error: %v", err)
				}
				_ = client.Conn.Close()
				if connected {
					b.RemoveClient(client)
				}
				return
			}
		case protocol.SUBSCRIBE:
			ok, err := b.HandleSUBSCRIBE(client, fixedHeader, payload)
			if err != nil || !ok {
				if err != nil {
					log.Printf("SUBSCRIBE error: %v", err)
				}
				_ = client.Conn.Close()
				if connected {
					b.RemoveClient(client)
				}
				return
			}
		case protocol.DISCONNECT:
			b.HandleDISCONNECT(client)
			return
		default:
			log.Println("Unsupported/Illegal packet detected")
			_ = client.Conn.Close()
			if connected {
				b.RemoveClient(client)
			}
			return
		}
	}
}
