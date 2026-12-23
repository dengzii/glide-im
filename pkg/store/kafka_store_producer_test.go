package store

import (
	"github.com/glide-im/glide/pkg/messages"
	"testing"
	"time"
)

func TestNewProducer(t *testing.T) {
	if testing.Short() {
		t.Skip("manual integration test: requires a Kafka broker at localhost:9092")
	}

	producer, err := NewKafkaProducer([]string{"localhost:9092"})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	err = producer.StoreMessage(&messages.ChatMessage{
		CliMid:  "1",
		Mid:     1,
		Seq:     1,
		From:    "2",
		To:      "2",
		Type:    2,
		Content: "2",
		SendAt:  2,
	})

	if err != nil {
		t.Error(err)
	}

	time.Sleep(time.Second)

}
