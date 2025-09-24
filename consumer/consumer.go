package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"

	_ "github.com/lib/pq"
	"github.com/segmentio/kafka-go"
)

type User struct {
	ID int `json:"id,omitempty"`
	Name string `json:"name"`
	Address string `json:"address"`
}

type KafkaRequest struct {
	ReqID  string `json:"reqid"`
	Message User `json:"message"`
	Ack    int  `json:"ack"`
	Action string `json:"action"`
	UserID  int `json:"userid"`
}

var ackWriter *kafka.Writer

func main() {
	db, err := sql.Open("postgres", "postgres://postgres:srrkFY09@localhost:5432/usersdb?sslmode=disable")
	if err != nil {
		log.Fatal("DB Connection Error:", err)
	}
	defer db.Close()

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic: "user-topic",
		GroupID: "consumer-group-1",
        StartOffset: kafka.LastOffset,

	})
	defer reader.Close()

	ackWriter = kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{"localhost:9092"},
		Topic: "ack-topic",
		
	})
	defer ackWriter.Close()

	log.Println("Consumer waiting for messages...")
	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Println("Kafka Read Error:", err)
			continue
		}

		var kafkaReq KafkaRequest
		if err := json.Unmarshal(msg.Value, &kafkaReq); err != nil {
			log.Println("JSON Unmarshal Error:", err)
			continue
		}

		fmt.Printf("User received → ID: %d| Name: %s | Address: %s| Action: %s | RequestID: %s\n",
			kafkaReq.Message.ID, kafkaReq.Message.Name, kafkaReq.Message.Address, kafkaReq.Action, kafkaReq.ReqID)

		
		_, err = db.Exec(`UPDATE kafkarequest SET ack = 1 WHERE reqid = $1`, kafkaReq.ReqID)
		if err != nil {
			log.Println("DB Update Error:", err)
		}

		// Push ACK back to producer via ack-topic
		kafkaReq.Ack = 1
		ackBytes, _ := json.Marshal(kafkaReq)
		err = ackWriter.WriteMessages(context.Background(), kafka.Message{
			Key:[]byte(kafkaReq.ReqID),
			Value: ackBytes,
		})
		if err != nil {
			log.Println("ACK Kafka Push Error:", err)
		}
	}
}
