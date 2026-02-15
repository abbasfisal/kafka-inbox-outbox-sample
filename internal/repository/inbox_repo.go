package repository

import (
	"database/sql"
	"encoding/json"
	"errors"
	"kafka-inbox-outbox-sample/internal/models"
)

type InboxRepo struct {
	DB *sql.DB
}

func NewInboxRepo(db *sql.DB) *InboxRepo {
	return &InboxRepo{DB: db}
}

// Save  new event , ignore duplicate
func (r *InboxRepo) Save(event models.InboxEvent) error {
	payload, _ := json.Marshal(event.Payload)
	query := `
        INSERT INTO inbox_events (outbox_event_id, event_type, payload, status, retry_count)
        VALUES ($1, $2, $3, 'pending', 0)
        ON CONFLICT (outbox_event_id) DO NOTHING;
    `
	_, err := r.DB.Exec(query, event.OutboxEventID, event.EventType, payload)
	return err
}

// UpdateStatus change event status
func (r *InboxRepo) UpdateStatus(outboxID string, status string) error {
	res, err := r.DB.Exec(`UPDATE inbox_events SET status=$1 WHERE outbox_event_id=$2`, status, outboxID)
	if err != nil {
		return err
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return errors.New("event not found")
	}
	return nil
}

// IncrementRetry increment retry count
func (r *InboxRepo) IncrementRetry(outboxID string) error {
	_, err := r.DB.Exec(`UPDATE inbox_events SET retry_count = retry_count + 1 WHERE outbox_event_id=$1`, outboxID)
	return err
}
