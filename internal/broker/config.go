package broker

import "time"

type Config struct {
	Addr            string
	TLSAddr         string
	TLSCertFile     string
	TLSKeyFile      string
	DashboardAddr   string
	QueueSize       int
	RetryInterval   time.Duration
	MaxInflight     int
	PersistencePath string
	Users           map[string]string
	ACL             []ACLRule
	AdminActions    bool
}

func DefaultConfig() Config {
	return Config{
		Addr:          ":1883",
		DashboardAddr: ":8080",
		QueueSize:     256,
		RetryInterval: 5 * time.Second,
		MaxInflight:   64,
		Users:         map[string]string{},
	}
}

type ACLRule struct {
	Username string
	Action   string
	Filter   string
}
