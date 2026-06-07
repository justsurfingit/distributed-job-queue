package main

import (
	"fmt"
	"log"
	"net"
	"os"
	"sync"
	"time"

	"github.com/justsurfingit/distributed-job-queue/internal/protocol"
)

type SafeConn struct {
	conn net.Conn
	mu   sync.Mutex
}

func NewSafeConn(conn net.Conn) *SafeConn {
	return &SafeConn{conn: conn}
}
func (s *SafeConn) WriteMessage(msg protocol.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return protocol.WriteMessage(s.conn, msg)
}
func main() {

	brokerAddr := os.Getenv("BROKER_ADDR")
	if brokerAddr == "" {
		brokerAddr = ":9000"
	}
	conn, err := net.Dial("tcp", brokerAddr)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	log.Println("Worker is live")
	workerID := fmt.Sprintf("worker-%d", os.Getpid())
	//register the worker
	safe := NewSafeConn(conn)
	safe.WriteMessage(protocol.Message{Type: protocol.TypeRegister, WorkerId: workerID})
	//heartbeat function
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			safe.WriteMessage(protocol.Message{
				Type:     protocol.TypeHeartbeat,
				WorkerId: workerID,
			})
		}
	}()
	for {
		//sending Deqeue Message to the Broker
		err = safe.WriteMessage(protocol.Message{
			Type:     protocol.TypeDequeue,
			WorkerId: workerID,
		})
		if err != nil {
			// log.Fatal(err)
			// here log.Fatal can't we used as small network hiccup will kill the entire process
			log.Printf("Error sending to broker: %v", err)
			return
		}
		//now we have to wait for the job
		//broker will send a job
		msg, err := protocol.ReadMessage(conn)
		if err != nil {
			log.Printf("Error reading from broker: %v", err)
			return
		}
		if msg.Type == protocol.TypeJob {
			log.Printf("Job Recieved: %s\n", msg.Payload)
			//doing the job....
			time.Sleep(2 * time.Second)
			var ackMsg = protocol.Message{
				Type:    protocol.TypeAck,
				Payload: "Job done and dusted",
				JobID:   msg.JobID,
			}
			err = protocol.WriteMessage(conn, ackMsg)
			if err != nil {
				log.Printf("Error Sending Ack to the broker for job id %s: %v", msg.JobID, err)
				return
			}

		} else {
			log.Printf("Unknown Message type recieved, %s", msg.Type)
		}

	}

}
