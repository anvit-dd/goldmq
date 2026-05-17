package broker

import (
	"time"

	"github.com/anvit-dd/goldmq/internal/packets"
)

type TransitStatus int

const (
	AwaitPUBACK TransitStatus = iota // for qos 1
	AwaitPUBREC
	AwaitPUBREL
	AwaitPUBCOMP
)

type InFlightIn struct {
	PacketID      uint16
	MessageStatus TransitStatus
	Message       *packets.PublishPacket
	CreatedAt     time.Time
}

type InFlightOut struct {
	PacketID      uint16
	MessageStatus TransitStatus
	Message       *packets.PublishPacket
	QoS           byte
	CreatedAt     time.Time
	RetryCount    int
}
