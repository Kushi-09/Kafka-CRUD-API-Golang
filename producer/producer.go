package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"

	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"github.com/segmentio/kafka-go"
)

type User struct {
	ID   int  `json:"id,omitempty"`
	Name  string `json:"name"`
	Address string `json:"address"`
}

type KafkaRequest struct {
	ReqID string `json:"reqid"`
	Message User   `json:"message"`
	Ack  int   `json:"ack"`
	Action string `json:"action"`
	UserID  int `json:"userid"`
}

var (
	db *sql.DB
	writer  *kafka.Writer
	ackReader *kafka.Reader
	ackTopicName = "ack-topic"
)

func main() {
	var err error
	db, err = sql.Open("postgres", "postgres://postgres:srrkFY09@localhost:5432/usersdb?sslmode=disable")
	if err != nil {
		log.Fatal("DB Connection Error:", err)
	}
	defer db.Close()

	writer = kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{"localhost:9092"},
		Topic: "user-topic",
	})
	defer writer.Close()

	// ACK listener
	ackReader = kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:  ackTopicName,
		GroupID: "producer-group-1",
		StartOffset: kafka.LastOffset,
	})
	defer ackReader.Close()

	go listenACKs()

	http.HandleFunc("/createuser", createUserHandler)
	http.HandleFunc("/updateuser", updateUserHandler)
	http.HandleFunc("/deleteuser", deleteUserHandler)

	log.Println("Producer running on port 8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func listenACKs() {
	for {
		msg, err := ackReader.ReadMessage(context.Background())
		if err != nil {
			log.Println("ACK Kafka Read Error:", err)
			continue
		}

		var ackReq KafkaRequest
		if err := json.Unmarshal(msg.Value, &ackReq) ; err != nil {
			log.Println("ACK JSON Unmarshal Error:", err)
			continue
		}

		log.Printf("ACK received for RequestID: %s (Action: %s)\n", ackReq.ReqID, ackReq.Action)
	}
}

// CREATE USER
func createUserHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Only POST allowed", http.StatusMethodNotAllowed)
		return
	}

	var user User
	if err := json.NewDecoder(r.Body).Decode(&user); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	err := db.QueryRow(`INSERT INTO userstable (name, address) VALUES ($1,$2) RETURNING id`, user.Name, user.Address).Scan(&user.ID)
	if err != nil {
		http.Error(w, "DB Insert Failed", http.StatusInternalServerError)
		log.Println("DB Insert Error:", err)
		return
	}

	kafkaReq := KafkaRequest{
		ReqID: uuid.New().String(),
		Message:user,
		Ack: 0,
		Action: "CREATE",
		UserID: user.ID,
	}

	msgBytes, _ := json.Marshal(kafkaReq.Message)
	_, err = db.Exec(`INSERT INTO kafkarequest (reqid,message,ack,action,userid) VALUES ($1,$2,$3,$4,$5)`, 
	                  kafkaReq.ReqID, msgBytes, kafkaReq.Ack, kafkaReq.Action, kafkaReq.UserID)
	if err != nil {
		http.Error(w, "KafkaRequest DB Insert Failed", http.StatusInternalServerError)
		return
	}

	kafkaBytes, _ := json.Marshal(kafkaReq)
	err = writer.WriteMessages(context.Background(), kafka.Message{
		Key: []byte(kafkaReq.ReqID),
		Value: kafkaBytes,
	})
	if err != nil {
		log.Println("Kafka Push Failed:", err)
	} else {
		log.Println("User pushed to Kafka:", kafkaReq.ReqID)
	}

	w.WriteHeader(http.StatusCreated)
	w.Write([]byte(fmt.Sprintf("User Created with ID: %d, RequestID: %s", user.ID, kafkaReq.ReqID)))
}

// UPDATE USER
func updateUserHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPatch {
		http.Error(w, "Only PATCH allowed", http.StatusMethodNotAllowed)
		return
	}

	var user User
	if err := json.NewDecoder(r.Body).Decode(&user); err != nil || user.ID == 0 {
		http.Error(w, "Invalid JSON or missing user ID", http.StatusBadRequest)
		return
	}

	_, err := db.Exec(`UPDATE userstable SET name=$1, address=$2 WHERE id=$3`,
		user.Name, user.Address, user.ID)
	if err != nil {
		http.Error(w, "DB Update Failed", http.StatusInternalServerError)
		log.Println("DB Update Error:", err)
		return
	}

	kafkaReq := KafkaRequest{
		ReqID: uuid.New().String(),
		Message:user,
		Ack:  0,
		Action:"UPDATE",
		UserID: user.ID,
	}

	msgBytes, _ := json.Marshal(kafkaReq.Message)
	_, err = db.Exec(`INSERT INTO kafkarequest (reqid,message,ack,action,userid) VALUES ($1,$2,$3,$4,$5)`,
		kafkaReq.ReqID, msgBytes, kafkaReq.Ack, kafkaReq.Action, kafkaReq.UserID)
	if err != nil {
		http.Error(w, "KafkaRequest DB Insert Failed", http.StatusInternalServerError)
		return
	}

	kafkaBytes, _ := json.Marshal(kafkaReq)
	err = writer.WriteMessages(context.Background(), kafka.Message{
		Key: []byte(kafkaReq.ReqID),
		Value:kafkaBytes,
	})
	if err != nil {
		log.Println("Kafka Push Failed:", err)
	} else {
		log.Println("User update pushed to Kafka:", kafkaReq.ReqID)
	}

	w.WriteHeader(http.StatusOK)
	w.Write([]byte(fmt.Sprintf("User Updated with ID: %d, RequestID: %s", user.ID, kafkaReq.ReqID)))
}

// DELETE USER
func deleteUserHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		http.Error(w, "Only DELETE allowed", http.StatusMethodNotAllowed)
		return
	}

	var user User
	if err := json.NewDecoder(r.Body).Decode(&user); err != nil || user.ID == 0 {
		http.Error(w, "Invalid JSON or missing user ID", http.StatusBadRequest)
		return
	}

	kafkaReq := KafkaRequest{
		ReqID: uuid.New().String(),
		Message: user,
		Ack: 0,
		Action:"DELETE",
		UserID: user.ID,
	}

	msgBytes, _ := json.Marshal(kafkaReq.Message)
	_, err := db.Exec(`INSERT INTO kafkarequest (reqid, message, ack, action, userid) VALUES ($1, $2, $3, $4, $5)`,
		kafkaReq.ReqID, msgBytes, kafkaReq.Ack, kafkaReq.Action, kafkaReq.UserID)
	if err != nil {
		log.Println("KafkaRequest DB Insert Failed:", err)
		http.Error(w, "KafkaRequest DB Insert Failed", http.StatusInternalServerError)
		return
	}

	_, err = db.Exec(`DELETE FROM userstable WHERE id=$1`, user.ID)
	if err != nil {
		log.Println("DB Delete Error:", err)
		http.Error(w, "DB Delete Failed", http.StatusInternalServerError)
		return
	}

	kafkaBytes, _ := json.Marshal(kafkaReq)
	err = writer.WriteMessages(context.Background(), kafka.Message{
		Key: []byte(kafkaReq.ReqID),
		Value: kafkaBytes,
	})
	if err != nil {
		log.Println("Kafka Push Failed:", err)
	} else {
		log.Println("User delete pushed to Kafka:", kafkaReq.ReqID)
	}

	w.WriteHeader(http.StatusOK)
	w.Write([]byte(fmt.Sprintf("User Deleted with ID: %d, RequestID: %s", user.ID, kafkaReq.ReqID)))
}
