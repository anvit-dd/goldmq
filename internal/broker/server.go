package broker

import (
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
)

func (b *Broker) Start() {
	port := ":1883"
	ln, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("Failed to listen on %s: %v", port, err)
	}
	defer ln.Close()
	fmt.Printf("Listening on %s\n", port)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	shutdown := make(chan struct{})
	go func() {
		<-sigChan
		fmt.Println("Shutting down server...")
		ln.Close()
		close(shutdown)
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-shutdown:
				log.Printf("Failed to accept connection: %v\n", err)
				return
			default:
				continue
			}
		}
		go b.HandleConnection(conn)
	}
}
