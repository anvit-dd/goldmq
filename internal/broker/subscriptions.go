package broker

import "time"

type SessionSubscription struct {
	QoS               byte
	RetainAsPublished bool
	RetainHandling    byte
	CreatedAt         time.Time
}
