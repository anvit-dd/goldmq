package main

import (
	"flag"
	"log"

	goldclient "github.com/anvit-dd/goldmq/pkg/client"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:1883", "broker address")
	id := flag.String("id", "goldmq-pub", "client id")
	topic := flag.String("topic", "goldmq/demo", "topic")
	message := flag.String("message", "hello from goldmq", "message")
	qos := flag.Int("qos", 0, "QoS 0, 1, or 2")
	retain := flag.Bool("retain", false, "retain message")
	flag.Parse()

	c, err := goldclient.Connect(goldclient.Options{Addr: *addr, ClientID: *id, CleanSession: true})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Disconnect()
	if err := c.Publish(*topic, []byte(*message), byte(*qos), *retain); err != nil {
		log.Fatal(err)
	}
}
