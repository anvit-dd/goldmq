package broker

type Subscription struct {
	ClientID string
	QoS      byte
}

func CreateSubscription(c *Client, qos byte) (*Subscription, error) {
	var sub Subscription
	sub = Subscription{ClientID: c.ID, QoS: qos}
	return &sub, nil
}
