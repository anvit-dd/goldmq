package main

import "github.com/anvit-dd/goldmq/internal/broker"

func main() {
	brker := broker.NewBroker()
	brker.Start()
}
