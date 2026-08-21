package event

import (
	"time"
)

type Event struct {
	ID              string    `json:"id"`
	Type            string    `json:"type"`
	UserID          string    `json:"user_id"`
	ClientTimestamp time.Time `json:"client_timestamp"`
	ServerTimestamp time.Time `json:"server_timestamp"`
}
