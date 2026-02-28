package broker

import (
	"errors"
	"io"
	"log"
	"net"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

func (b *Broker) HandleConnection(conn net.Conn) {
	client := NewClient(conn)
	for {
		fixedHeader, payload, err := protocol.ReadPacket(client.Conn)
		if err != nil {
			if errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF) {
				return
			}
			log.Println(err)
			return
		}

		packetType := fixedHeader >> 4

		switch packetType {
		case protocol.CONNECT:
			b.HandleCONNECT(client, payload)
		}
	}
}
