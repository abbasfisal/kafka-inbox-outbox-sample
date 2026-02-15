package main

import (
	"context"
	"encoding/json"
	"kafka-inbox-outbox-sample/internal/db"
	"kafka-inbox-outbox-sample/internal/kafka"
	"kafka-inbox-outbox-sample/internal/repository"
	"kafka-inbox-outbox-sample/internal/service"
	"kafka-inbox-outbox-sample/internal/worker"

	"kafka-inbox-outbox-sample/internal/models"
	"log"
)

func main() {
	ctx := context.Background()

	pg := db.ConnectDB()
	repo := repository.NewInboxRepo(pg)
	svc := service.NewInboxService(repo)
	consumer := kafka.NewConsumer("localhost:9092", "payment-events", "inbox-group")
	retryWorker := worker.NewRetryWorker(repo, 3)

	go retryWorker.Start(ctx)

	for {
		msg, err := consumer.FetchMessage(ctx)
		if err != nil {
			log.Println("Failed to fetch message:", err)
			continue
		}

		var payload map[string]interface{}
		json.Unmarshal(msg.Value, &payload)
		event := models.InboxEvent{
			OutboxEventID: payload["outbox_event_id"].(string),
			EventType:     payload["event_type"].(string),
			Payload:       payload,
		}

		err = svc.ProcessEvent(ctx, event)
		if err != nil {
			log.Println("Error processing event:", err)
			continue // اجازه می‌دهیم Retry Worker دوباره امتحان کند
		}

		repo.Save(event)
		consumer.CommitMessage(ctx, msg)
	}
}
