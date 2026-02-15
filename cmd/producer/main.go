package main

import (
	"context"
	"fmt"
	"kafka-inbox-outbox-sample/internal/kafka"

	"log"
)

func main() {
	ctx := context.Background()
	producer := kafka.NewProducer("localhost:9092", "payment-events")

	for i := 1; i <= 10; i++ {
		payload := map[string]interface{}{
			"outbox_event_id": fmt.Sprintf("evt-%d", i),
			"event_type":      "payment",
			"amount":          i * 10,
		}
		if err := producer.SendMessage(ctx, payload["outbox_event_id"].(string), payload); err != nil {
			log.Println("Failed to send:", err)
		}
	}
	log.Println("All messages sent")
}
