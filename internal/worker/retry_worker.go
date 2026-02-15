package worker

import (
	"context"
	"kafka-inbox-outbox-sample/internal/repository"

	"log"
	"time"
)

type RetryWorker struct {
	repo       *repository.InboxRepo
	maxRetries int
}

func NewRetryWorker(repo *repository.InboxRepo, maxRetries int) *RetryWorker {
	return &RetryWorker{repo: repo, maxRetries: maxRetries}
}

func (w *RetryWorker) Start(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.retryPending()
		}
	}
}

func (w *RetryWorker) retryPending() {
	rows, err := w.repo.DB.Query("SELECT outbox_event_id, retry_count FROM inbox_events WHERE status='pending'")
	if err != nil {
		log.Println("Failed to fetch pending events:", err)
		return
	}
	defer rows.Close()

	for rows.Next() {
		var id string
		var retries int
		rows.Scan(&id, &retries)

		if retries >= w.maxRetries {
			log.Println("Moving to DLQ:", id)
			w.repo.UpdateStatus(id, "failed") // DLQ
			continue
		}

		log.Println("Retrying event:", id)
		w.repo.IncrementRetry(id)
	}
}
