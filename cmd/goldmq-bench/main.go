package main

import (
	"flag"
	"fmt"
	"log"
	"sync"
	"time"

	goldclient "github.com/anvit-dd/goldmq/pkg/client"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:1883", "broker address")
	clients := flag.Int("clients", 100, "publisher clients")
	messages := flag.Int("messages", 100, "messages per client")
	qos := flag.Int("qos", 0, "QoS")
	flag.Parse()

	start := time.Now()
	var wg sync.WaitGroup
	for i := range *clients {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c, err := goldclient.Connect(goldclient.Options{Addr: *addr, ClientID: fmt.Sprintf("bench-%d", i), CleanSession: true})
			if err != nil {
				log.Printf("connect: %v", err)
				return
			}
			defer c.Disconnect()
			for n := 0; n < *messages; n++ {
				_ = c.Publish("bench/goldmq", []byte("payload"), byte(*qos), false)
			}
		}(i)
	}
	wg.Wait()
	total := *clients * *messages
	elapsed := time.Since(start)
	fmt.Printf("sent=%d elapsed=%s rate=%.2f msg/s\n", total, elapsed, float64(total)/elapsed.Seconds())
}
