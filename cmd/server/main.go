package main

import "github.com/anvit-dd/goldmq/internal/broker"

func main() {
	b := broker.NewBroker(broker.DefaultConfig())
	defer b.Close()
	b.Start()
}
