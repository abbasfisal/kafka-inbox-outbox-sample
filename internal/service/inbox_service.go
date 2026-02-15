package service

import (
	"context"
	"kafka-inbox-outbox-sample/internal/models"
	"kafka-inbox-outbox-sample/internal/repository"

	"log"
)

type InboxService struct {
	repo *repository.InboxRepo
}

func NewInboxService(repo *repository.InboxRepo) *InboxService {
	return &InboxService{repo: repo}
}

func (s *InboxService) ProcessEvent(ctx context.Context, event models.InboxEvent) error {

	log.Println("Processing Event:", event.OutboxEventID)

	if event.RetryCount < 2 {
		return &TemporaryError{}
	}
	return nil
}

type TemporaryError struct{}

func (e *TemporaryError) Error() string { return "temporary error, retry needed" }
