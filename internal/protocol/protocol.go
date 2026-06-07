package protocol

import (
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
)

const (
	TypeEnqueue   = "ENQUEUE"   // Producer → Broker: "here's a new job"
	TypeDequeue   = "DEQUEUE"   // Worker  → Broker: "give me a job"
	TypeAck       = "ACK"       // Worker  → Broker: "job done"
	TypeJob       = "JOB"       // Broker  → Worker: "here's your job"
	TypeErr       = "ERROR"     // Broker  → anyone: "something went wrong"
	TypeHeartbeat = "HEARTBEAT" // Worker → Broker: "I'm alive"
	TypeRegister  = "REGISTER"  // Worker → Broker: "I'm worker-X, track me"
)

type Message struct {
	Type    string
	JobID   string
	Payload string
	WorkerId string
}

func WriteMessage(conn net.Conn, msg Message) error {
	//Coverting msg to byte
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	//length Prefixed method
	length := uint32(len(data))
	if err := binary.Write(conn, binary.BigEndian, length); err != nil {
		return err
	}
	//data now
	_, err = conn.Write(data)
	if err != nil {
		return err
	}
	return nil
}

func ReadMessage(conn net.Conn) (Message, error) {
	//reading the length
	var length uint32
	err := binary.Read(conn, binary.BigEndian, &length)
	if err != nil {
		return Message{}, err
	}
	//reading the data
	data := make([]byte, length)
	_, err = io.ReadFull(conn, data)
	if err != nil {
		return Message{}, err
	}
	var msg Message
	if err := json.Unmarshal(data, &msg); err != nil {
		return Message{}, err
	}

	return msg, nil
}
