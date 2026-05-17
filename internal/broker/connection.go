package broker

import (
	"errors"
	"io"
	"log"
	"net"
	"syscall"
	"time"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func (b *Broker) HandleConnection(conn net.Conn) {
	client := NewClient(conn, b)
	connected := false
	defer func() {
		if connected && !client.graceful {
			b.publishWill(client)
			b.recordEvent(Event{Type: "disconnect", ClientID: client.Session.ClientID, Time: time.Now(), Message: "unexpected"})
		}
	}()
	for {
		if connected && client.Session != nil && client.Session.KeepAlive > 0 {
			_ = client.Conn.SetReadDeadline(time.Now().Add(time.Duration(client.Session.KeepAlive) * 3 * time.Second / 2))
		}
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
		if err := validateFixedHeader(packetType, fixedHeader); err != nil {
			log.Printf("protocol violation: %v", err)
			_ = client.Conn.Close()
			if connected {
				b.RemoveClient(client)
			}
			return
		}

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

		log.Printf("Packet type: %d", packetType)
		switch packetType {
		case protocol.CONNECT:
			err := b.HandleCONNECT(client, payload)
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
		case protocol.PUBACK:
			if err := b.HandlePUBACK(client, payload); err != nil {
				log.Printf("PUBACK error: %v", err)
				client.Close()
				return
			}
		case protocol.PUBREC:
			if err := b.HandlePUBREC(client, payload); err != nil {
				log.Printf("PUBREC error: %v", err)
				client.Close()
				return
			}
		case protocol.PUBREL:
			if err := b.HandlePUBREL(client, fixedHeader, payload); err != nil {
				log.Printf("PUBREL error: %v", err)
				client.Close()
				return
			}
		case protocol.PUBCOMP:
			if err := b.HandlePUBCOMP(client, payload); err != nil {
				log.Printf("PUBCOMP error: %v", err)
				client.Close()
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
		case protocol.UNSUBSCRIBE:
			ok, err := b.HandleUNSUBSCRIBE(client, fixedHeader, payload)
			if err != nil || !ok {
				if err != nil {
					log.Printf("UNSUBSCRIBE error: %v", err)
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

func validateFixedHeader(packetType byte, fixedHeader byte) error {
	flags := fixedHeader & 0x0F
	switch packetType {
	case protocol.PUBREL, protocol.SUBSCRIBE, protocol.UNSUBSCRIBE:
		if flags != 0x02 {
			return errors.New("invalid fixed header flags")
		}
	case protocol.PUBLISH:
		if ((fixedHeader >> 1) & 0x03) == 0x03 {
			return errors.New("invalid publish qos")
		}
	default:
		if packetType == 0 || packetType == 15 {
			return errors.New("reserved packet type")
		}
		if flags != 0 {
			return errors.New("invalid fixed header flags")
		}
	}
	return nil
}
