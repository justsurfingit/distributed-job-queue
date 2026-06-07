package broker

import (
	"log"
	"net"

	"github.com/justsurfingit/distributed-job-queue/internal/protocol"
	"github.com/justsurfingit/distributed-job-queue/internal/queue"
	"github.com/justsurfingit/distributed-job-queue/internal/storage"
)

type Broker struct {
	queue    *queue.JobQueue
	listener net.Listener
	store    *storage.Store
}

func NewBroker(addr string, capacity int) (*Broker, error) {
	neoQueue := queue.NewJobQueue(capacity, 3)
	go neoQueue.StartHealthMonitor()
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	
	store, err := storage.NewStore("data")
	if err != nil {
		return nil, err
	}

	recoveredJobs, err := store.Recover()
	if err == nil {
		var liveJobs []storage.JobRecord
		for _, rj := range recoveredJobs {
			neoQueue.Enqueue(queue.Job{
				ID:       rj.ID,
				Payload:  rj.Payload,
				Retries:  rj.Retries,
				WorkerID: rj.WorkerID,
			})
			liveJobs = append(liveJobs, rj)
		}
		store.Compact(liveJobs)
		log.Printf("Recovered %d jobs from WAL", len(liveJobs))
	} else {
		log.Printf("WAL recovery failed or no WAL found: %v", err)
	}

	return &Broker{
		queue:    neoQueue,
		listener: listener,
		store:    store,
	}, nil
}

func (b *Broker) Start() {
	log.Println("Broker started")
	for {
		netConn, err := b.listener.Accept()
		if err != nil {
			log.Println("Accept Error: ", err)
			continue
		}
		go b.handleConn(netConn)
	}
}

func (b *Broker) handleConn(conn net.Conn) {
	defer conn.Close()
	for {
		msg, err := protocol.ReadMessage(conn)
		if err != nil {
			log.Printf("Client Disconnected or read error: %v", err)
			return
		}
		switch msg.Type {
		case protocol.TypeEnqueue:
			b.handleEnqueue(conn, msg)
		case protocol.TypeDequeue:
			b.handleDequeue(conn, msg)
		case protocol.TypeAck:
			b.handleAck(msg)
		case protocol.TypeRegister:
			b.handleRegister(conn, msg)
		case protocol.TypeHeartbeat:
			b.handleHeartbeat(msg)
		default:
			log.Printf("Unknown message type: %s", msg.Type)
		}
	}
}
func getJobFromMessage(msg protocol.Message) queue.Job {
	var jobEntry queue.Job
	jobEntry.ID = msg.JobID
	jobEntry.Payload = msg.Payload
	jobEntry.Retries = 0
	return jobEntry
}
func (b *Broker) handleEnqueue(conn net.Conn, msg protocol.Message) {
	job := getJobFromMessage(msg)
	
	// WAL integration: write to disk before enqueueing to memory
	err := b.store.WriteJob(storage.JobRecord{
		ID:       job.ID,
		Payload:  job.Payload,
		Retries:  job.Retries,
		WorkerID: job.WorkerID,
	})
	if err != nil {
		log.Printf("Failed to write job to WAL: %v", err)
		return // Do not enqueue if WAL fails
	}

	b.queue.Enqueue(job)
	//we have to send Ack to the producer
	var ackMessage protocol.Message
	ackMessage = protocol.Message{
		Type:    protocol.TypeAck,
		JobID:   msg.JobID,
		Payload: "ACK",
	}
	protocol.WriteMessage(conn, ackMessage)

}

func (b *Broker) handleDequeue(conn net.Conn, msg protocol.Message) {
	curJob := b.queue.Dequeue(msg.WorkerId)
	//Have to sned this job to the worker
	protocol.WriteMessage(conn, protocol.Message{
		Type:    protocol.TypeJob,
		JobID:   curJob.ID,
		Payload: curJob.Payload,
	})
}

func (b *Broker) handleAck(msg protocol.Message) {
	b.store.Acknowledge(msg.JobID)
	b.queue.Acknowledge(msg.JobID)
}
func (b *Broker) handleRegister(conn net.Conn, msg protocol.Message) {
	b.queue.RegisterWorker(msg.WorkerId)
	log.Printf("Worker: %s registered for job id: %s", msg.WorkerId, msg.JobID)
}
func (b *Broker) handleHeartbeat(msg protocol.Message) {
	b.queue.Heartbeat(msg.WorkerId)
}
