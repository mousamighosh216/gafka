package event

import (
	"time"
)

type DLQEvent struct {
	Event             Event     `json:"event"`
	OriginalTopic     string    `json:"original_topic"`
	OriginalPartition int32     `json:"original_partition"`
	OriginalOffset    int64     `json:"original_offset"`
	RetryCount        int       `json:"retry_count"`
	FailureReason     string    `json:"failure_reason"`
	FailedAt          time.Time `json:"failed_at"`
}
