package main

import (
	"flag"
	"log"
	"strings"

	"github.com/anvit-dd/goldmq/internal/broker"
)

func main() {
	addr := flag.String("addr", ":1883", "MQTT TCP listen address")
	dashboard := flag.String("dashboard", ":8080", "dashboard listen address")
	data := flag.String("data", "", "BadgerDB data path; empty uses memory store")
	tlsAddr := flag.String("tls-addr", "", "MQTT TLS listen address")
	tlsCert := flag.String("tls-cert", "", "TLS cert file")
	tlsKey := flag.String("tls-key", "", "TLS key file")
	user := flag.String("user", "", "username:bcrypt-hash auth entry")
	flag.Parse()

	users := map[string]string{}
	if *user != "" {
		parts := strings.SplitN(*user, ":", 2)
		if len(parts) == 2 {
			users[parts[0]] = parts[1]
		}
	}

	b := broker.NewBroker(broker.Config{
		Addr: *addr, DashboardAddr: *dashboard, PersistencePath: *data,
		TLSAddr: *tlsAddr, TLSCertFile: *tlsCert, TLSKeyFile: *tlsKey, Users: users,
	})
	defer b.Close()
	log.Printf("GoldMQ starting on %s", *addr)
	b.Start()
}
