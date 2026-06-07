package main

import (
	"log"
	"net"

	"github.com/justsurfingit/distributed-job-queue/internal/protocol"
)

func main() {
	conn, err := net.Dial("tcp", ":9000")
	if err != nil {
		log.Fatal("Cannot connect to broker:", err)
	}
	defer conn.Close()

	// Send one job to the broker
	err = protocol.WriteMessage(conn, protocol.Message{
		Type:    protocol.TypeEnqueue,
		JobID:   "job-001",
		Payload: "process this data",
	})
	if err != nil {
		log.Fatal("Failed to send job:", err)
	}
	log.Println("Job enqueued successfully")

	// Wait for broker's ACK confirmation
	msg, err := protocol.ReadMessage(conn)
	if err != nil {
		log.Fatal("Failed to read ACK:", err)
	}
	log.Printf("Broker responded: Type=%s JobID=%s", msg.Type, msg.JobID)
}
