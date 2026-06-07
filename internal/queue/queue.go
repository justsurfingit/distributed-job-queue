package queue

import (
	"log"
	"sync"
	"time"
)

type Job struct {
	ID       string
	Payload  string
	Retries  int
	WorkerID string
}

type JobQueue struct {
	jobs       chan Job
	inFlight   map[string]Job
	retryCount map[string]int
	mu         sync.Mutex
	maxRetries int
	workers    map[string]time.Time
	//worker store heartbeat from the worker
	dlq []Job
}

func NewJobQueue(capacity int, maxRetries int) *JobQueue {
	return &JobQueue{
		jobs:       make(chan Job, capacity),
		inFlight:   make(map[string]Job),
		retryCount: make(map[string]int),
		maxRetries: maxRetries,
		workers:    make(map[string]time.Time),
	}

}
func (jq *JobQueue) Enqueue(job Job) {
	//no mutex will be required as these are channels are already thread safe
	jq.jobs <- job
}
func (jq *JobQueue) Dequeue(workerID string) Job {
	// pull the job from the channel — blocks if empty (zero CPU, correct)
	neoJob := <-jq.jobs
	neoJob.WorkerID = workerID // tag the job with who owns it
	jq.mu.Lock()
	defer jq.mu.Unlock()
	jq.inFlight[neoJob.ID] = neoJob
	return neoJob
}
func (jq *JobQueue) Acknowledge(jobID string) {
	jq.mu.Lock()
	defer jq.mu.Unlock()
	delete(jq.inFlight, jobID)
	delete(jq.retryCount, jobID)
	log.Printf("Job %s acknowledged", jobID)
}
func (jq *JobQueue) RegisterWorker(workerId string) {
	jq.mu.Lock()
	defer jq.mu.Unlock()
	jq.workers[workerId] = time.Now()
}
func (jq *JobQueue) Heartbeat(workerId string) {
	jq.mu.Lock()
	defer jq.mu.Unlock()
	jq.workers[workerId] = time.Now()
}
func (jq *JobQueue) StartHealthMonitor() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		jq.evictDeadWorkers()
	}
}
func (jq *JobQueue) evictDeadWorkers() {
	jq.mu.Lock()
	defer jq.mu.Unlock()
	var evictedWorker map[string]bool
	evictedWorker = make(map[string]bool)

	for key, val := range jq.workers {
		// If time.Since(lastSeen) > 15s → worker is dead
		if time.Since(val) > 15*time.Second {
			delete(jq.workers, key)
			evictedWorker[key] = true
			log.Printf("Worker %s evicted", key)
		}
	}
	// now check for the inFlight Job handled by dead worker
	for key, val := range jq.inFlight {
		if evictedWorker[val.WorkerID] {
			//check for attemps
			if jq.retryCount[key] < jq.maxRetries {
				jq.retryCount[key]++
				select {
				case jq.jobs <- val:
					log.Printf("Job %s re-queued (attempt %d)", val.ID, jq.retryCount[val.ID])
				default:
					log.Printf("Queue full — could not re-queue job %s", val.ID)
				}
				delete(jq.inFlight, key)
			} else {
				log.Printf("Job %s exceeded max retries, moving to DLQ", val.ID)
				jq.dlq = append(jq.dlq, val)
				delete(jq.inFlight, key)
				delete(jq.retryCount, key)
			}
		}
	}
}
func (jq *JobQueue) GetDLQ() []Job {
	jq.mu.Lock()
	defer jq.mu.Unlock()
	dlqCopy := make([]Job, len(jq.dlq))
	copy(dlqCopy, jq.dlq)
	return dlqCopy
}
