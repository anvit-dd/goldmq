package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	goldclient "github.com/anvit-dd/goldmq/pkg/client"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:1883", "broker address")
	id := flag.String("id", "goldmq-sub", "client id")
	filter := flag.String("filter", "#", "topic filter")
	qos := flag.Int("qos", 0, "QoS 0, 1, or 2")
	flag.Parse()

	c, err := goldclient.Connect(goldclient.Options{Addr: *addr, ClientID: *id, CleanSession: true})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Disconnect()
	if err := c.Subscribe(*filter, byte(*qos), func(topic string, payload []byte) {
		fmt.Printf("%s %s\n", topic, payload)
	}); err != nil {
		log.Fatal(err)
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
}
