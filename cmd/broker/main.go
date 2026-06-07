package main

import (
	"log"
	"os"

	"github.com/justsurfingit/distributed-job-queue/internal/broker"
)

func main() {
	addr := os.Getenv("BROKER_ADDR")
	if addr == "" {
		addr = ":9000"
	}
	b, err := broker.NewBroker(addr, 100)
	if err != nil {
		log.Fatal(err)
	}
	b.Start()
}
