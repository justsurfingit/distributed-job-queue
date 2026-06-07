# Distributed Job Queue

> A production-grade, fault-tolerant distributed job queue built from scratch in Go — no Kafka, no Redis, no RabbitMQ.

This project implements a Mini-Kafka/SQS-style message broker with a custom binary TCP protocol, heartbeat-based fault detection, automatic job re-queuing, Dead Letter Queue (DLQ), and crash-safe persistence via a Write-Ahead Log (WAL) built from a custom LSM-Tree storage engine.

---

## Architecture

```
┌─────────────┐                                    ┌─────────────────────────────────┐
│  Producer   │──── ENQUEUE(jobID, payload) ───────▶│                                 │
└─────────────┘                                    │           BROKER                 │
                                                   │                                 │
┌─────────────┐◀─── JOB(jobID, payload) ──────────│  ┌─────────┐   ┌─────────────┐ │
│  Worker A   │──── ACK(jobID) ───────────────────▶│  │JobQueue │   │  WAL Store  │ │
│             │──── HEARTBEAT every 5s ────────────▶│  │(chan)   │   │  (LSM-WAL)  │ │
└─────────────┘                                    │  └─────────┘   └─────────────┘ │
                                                   │       │                         │
┌─────────────┐     Worker dies → broker detects   │  ┌─────────┐   ┌─────────────┐ │
│  Worker B   │◀─── job re-queued automatically ───│  │ inFlight│   │     DLQ     │ │
└─────────────┘                                    │  │  map    │   │  ([]Job)    │ │
                                                   │  └─────────┘   └─────────────┘ │
                                                   └─────────────────────────────────┘
```

---

## Features

| Feature | Details |
|---|---|
| **Custom Wire Protocol** | Length-prefixed binary framing (4-byte header + JSON body) over raw TCP |
| **Thread-Safe Job Queue** | Buffered Go channels + `sync.Mutex` — zero lock contention on hot path |
| **Concurrent Workers** | Multiple workers pull jobs simultaneously; each job dispatched to exactly one worker |
| **In-Flight Tracking** | Every dispatched job tracked by `workerID` — broker knows who owns what |
| **Heartbeat Monitoring** | Workers ping every 5s; broker evicts workers silent for 15s |
| **Automatic Re-queueing** | Dead worker's in-flight jobs automatically re-queued for another worker |
| **Retry Logic** | Configurable `maxRetries`; failed jobs increment counter across re-queues |
| **Dead Letter Queue** | Jobs exceeding `maxRetries` land in DLQ — inspectable via `GetDLQ()` |
| **Crash-Safe Persistence** | WAL write before memory enqueue — broker survives crashes with zero job loss |
| **WAL Compaction** | On startup, WAL is replayed and compacted — only live jobs survive |
| **Dockerised** | One command spins up broker + 3 workers |

---

## Quick Start

### Run Locally

```bash
# Clone the repo
git clone https://github.com/justsurfingit/distributed-job-queue
cd distributed-job-queue

# Terminal 1 — start broker
go run ./cmd/broker

# Terminal 2 — start worker
go run ./cmd/worker

# Terminal 3 — enqueue jobs
go run ./cmd/producer
```

### Run with Docker

```bash
# Spin up broker + 3 workers
docker-compose up --build

# Enqueue jobs from your machine
go run ./cmd/producer
```

Scale workers up or down:
```bash
docker-compose up --scale worker=5
```

---

## Wire Protocol

Every message is framed with a 4-byte length prefix followed by a JSON body. This solves TCP's streaming nature — the reader knows exactly how many bytes to consume before parsing.

```
┌────────────────┬──────────────────────────────────┐
│  Length (4B)   │         JSON Payload              │
│  uint32 BE     │  {"Type":"DEQUEUE","WorkerId":...}│
└────────────────┴──────────────────────────────────┘
```

**Message Types:**

| Type | Direction | Purpose |
|---|---|---|
| `ENQUEUE` | Producer → Broker | Submit a new job |
| `DEQUEUE` | Worker → Broker | Request next available job |
| `JOB` | Broker → Worker | Deliver a job |
| `ACK` | Worker → Broker | Confirm job completion |
| `REGISTER` | Worker → Broker | Register worker for heartbeat tracking |
| `HEARTBEAT` | Worker → Broker | Signal worker is alive |
| `ERROR` | Broker → Anyone | Signal an error |

---

## Fault Tolerance — How It Works

### Heartbeat Cycle

```
Worker                          Broker
  │                               │
  │──── REGISTER(workerID) ──────▶│  workers["worker-1234"] = now()
  │                               │
  │──── HEARTBEAT every 5s ──────▶│  workers["worker-1234"] = now()
  │                               │
  │   [Worker crashes]            │
  │                               │
  │              [15s passes]     │
  │                               │  evictDeadWorkers()
  │                               │  → worker-1234 not seen for 15s
  │                               │  → find all inFlight[job] where job.WorkerID == "worker-1234"
  │                               │  → retryCount[job]++ < maxRetries?
  │                               │     YES → re-queue (non-blocking select)
  │                               │     NO  → move to DLQ
```

### Deadlock-Safe Re-queuing

Re-queuing inside `evictDeadWorkers` is done with a non-blocking channel send to prevent deadlock:

```go
// Mutex is held here — blocking send would deadlock
select {
case jq.jobs <- job:
    // re-queued successfully
default:
    // queue full — log and skip (don't block, don't deadlock)
}
```

### Delivery Guarantee

This system implements **at-least-once delivery**. A job may be processed more than once if:
- A worker processes the job but crashes before sending `ACK`
- The broker re-queues the job for another worker

For true exactly-once semantics, consumers should implement idempotent job handlers.

---

## Persistence — Write-Ahead Log

The broker uses a WAL from a [custom-built LSM-Tree storage engine](https://github.com/justsurfingit/lsm-db) for crash-safe persistence.

**Enqueue flow:**
```
1. WAL.Append(jobID, jobJSON)  ← written to disk first (fsync'd)
2. jobs channel <- job          ← then placed in memory
```

**ACK flow:**
```
1. WAL.Append(jobID, TOMBSTONE) ← mark done on disk
2. delete from inFlight          ← clean up memory
```

**Crash Recovery:**
```
Broker restarts
  → WAL.GetAll() — read every entry
  → build map[jobID]latestValue
  → skip tombstoned entries (ACK'd jobs)
  → re-enqueue surviving jobs into memory channel
  → compact WAL — rewrite with only live jobs
```

Why WAL before memory? If the broker writes to memory first and crashes before WAL, the job is silently lost. WAL-first guarantees the job exists on disk before any worker ever sees it.

---

## Design Decisions

### Why raw TCP over HTTP?
HTTP adds ~200-500 bytes of header overhead per message. For a job queue handling thousands of messages per second, a custom binary protocol with a 4-byte length header is orders of magnitude more efficient.

### Why channels for the job queue, not a slice + mutex?
Channels are Go's built-in blocking primitive — `<-jq.jobs` blocks the goroutine at zero CPU cost until a job arrives. A slice + mutex would require polling (`for { lock; check; unlock; sleep }`), wasting CPU and adding latency.

### Why WAL-only, not a full LSM-Tree?
A job queue's access pattern — sequential appends on enqueue, full scan on crash recovery — maps perfectly to a WAL. The full LSM-Tree stack (MemTable → SSTable → Compaction) is designed for random reads and range queries, which a job queue never needs.

### Why non-blocking channel send in evictDeadWorkers?
`evictDeadWorkers` holds the queue mutex. A blocking channel send (`jq.jobs <- job`) while holding the mutex causes deadlock if the channel is full — `Dequeue` can't drain the channel because it also needs the mutex. `select { case jq.jobs <- job: default: }` escapes immediately if the channel is full.

---

## Project Structure

```
distributed-job-queue/
├── cmd/
│   ├── broker/main.go      # Broker entry point
│   ├── worker/main.go      # Worker entry point
│   └── producer/main.go    # Producer (test client)
├── internal/
│   ├── broker/broker.go    # TCP server, connection handler, message dispatch
│   ├── queue/queue.go      # JobQueue: channels, mutex, heartbeat, DLQ
│   ├── protocol/protocol.go# Wire protocol: ReadMessage / WriteMessage
│   └── storage/storage.go  # WAL wrapper: WriteJob / Acknowledge / Recover
├── Dockerfile.broker
├── Dockerfile.worker
├── docker-compose.yml
└── go.mod
```

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `BROKER_ADDR` | `:9000` | Address the broker listens on / workers connect to |

---

## Tech Stack

- **Language**: Go 1.22
- **Persistence**: Custom WAL from [lsm-db](https://github.com/justsurfingit/lsm-db)
- **Transport**: Raw TCP with custom binary framing
- **Concurrency**: Goroutines, `sync.Mutex`, buffered channels, `select`

---

## Roadmap

- [x] Phase 1 — Broker + TCP server + wire protocol
- [x] Phase 2 — Worker pool + job dispatch + ACK
- [x] Phase 3 — Fault tolerance: heartbeats, eviction, re-queue, DLQ
- [ ] Phase 4 — WAL persistence + crash recovery (in progress)
- [ ] Phase 5 — Metrics endpoint (jobs queued, in-flight, DLQ size)
- [ ] Phase 6 — TLS support for broker-worker communication

---

## Related Projects

- [lsm-db](https://github.com/justsurfingit/lsm-db) — The custom LSM-Tree storage engine whose WAL powers this queue's persistence layer
