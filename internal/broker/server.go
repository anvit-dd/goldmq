package broker

import (
	"crypto/tls"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
)

func (b *Broker) Start() {
	b.StartDashboard()
	if b.config.TLSAddr != "" && b.config.TLSCertFile != "" && b.config.TLSKeyFile != "" {
		go b.startTLS()
	}
	port := b.config.Addr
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

func (b *Broker) startTLS() {
	cert, err := tls.LoadX509KeyPair(b.config.TLSCertFile, b.config.TLSKeyFile)
	if err != nil {
		log.Printf("TLS disabled: %v", err)
		return
	}
	ln, err := tls.Listen("tcp", b.config.TLSAddr, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
	if err != nil {
		log.Printf("failed to listen TLS on %s: %v", b.config.TLSAddr, err)
		return
	}
	defer ln.Close()
	log.Printf("TLS listening on %s", b.config.TLSAddr)
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go b.HandleConnection(conn)
	}
}
