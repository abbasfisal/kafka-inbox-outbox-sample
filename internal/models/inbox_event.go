package models

import "time"

type InboxEvent struct {
	ID            int64                  `db:"id"`
	OutboxEventID string                 `db:"outbox_event_id"`
	EventType     string                 `db:"event_type"`
	Payload       map[string]interface{} `db:"payload"`
	Status        string                 `db:"status"` // pending, processed, failed
	RetryCount    int                    `db:"retry_count"`
	CreatedAt     time.Time              `db:"created_at"`
}
