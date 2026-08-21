package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"gafka/internal/db"
	"gafka/internal/event"

	"github.com/twmb/franz-go/pkg/kgo"
)

//by default offsets are managed inside audit-group

func main() {
	client, err := kgo.NewClient(kgo.SeedBrokers("localhost:9092"), kgo.ConsumerGroup("audit-group"), kgo.ConsumeTopics("user-events"))
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx := context.Background()
	store, err := db.NewPostgresStore(
		ctx,
		"postgres://admin:password@localhost:5432/auditdb",
	)
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close(ctx)

	log.Println("Audit consumer started...")

	for {
		fetches := client.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, err := range errs {
				log.Println(err)
			}
			continue
		}
		fetches.EachRecord(func(record *kgo.Record) {
			var evt event.Event
			var lastErr error

			const maxRetries = 3

			if err := json.Unmarshal(record.Value, &evt); err != nil {
				log.Println("Failed to unmarshal:", err)
				return
			}
			processed := false
			for attempt := 1; attempt <= maxRetries; attempt++ {
				log.Printf("CHECK2")

				inserted, err := store.InsertAuditLog(ctx, evt)

				if err == nil {
					processed = true

					if inserted {
						log.Printf("Event %s inserted into PostgreSQL", evt.ID)
					} else {
						log.Printf("Event %s already exists, skipping", evt.ID)
					}

					break
				}

				log.Printf("CHECK1")

				lastErr = err

				log.Printf("attempt %d/%d failed for event %s: %v", attempt, maxRetries, evt.ID, err)
				time.Sleep(time.Second)
			}

			log.Printf("CHECK3")

			if !processed {
				log.Printf("Event %s failed after %d retries. Sending to DLQ", evt.ID, maxRetries)

				if lastErr == nil {
					log.Println("BUG: event failed but lastErr is nil")
					return
				}

				reason := lastErr.Error()
				if err := publishToDLQ(ctx, client, record, maxRetries, reason); err != nil {
					log.Printf("Failed to publish to DLQ: %v", err)
					return
				}
				log.Printf("Event %s successfully moved to DLQ", evt.ID)
			}
			// adding this commit record here gives us the flixiblity to only commit
			// records to the offset if data successfully enters db

			err := client.CommitRecords(ctx, record)
			if err != nil {
				log.Println("commit failed:", err)
				return
			}
		})
	}
}

func publishToDLQ(
	ctx context.Context,
	client *kgo.Client,
	record *kgo.Record,
	retryCount int,
	failureReason string,
) error {

	var evt event.Event

	if err := json.Unmarshal(record.Value, &evt); err != nil {
		return fmt.Errorf(
			"failed to unmarshal event for DLQ: %w",
			err,
		)
	}

	log.Printf(
		"DEBUG: DLQ decoded event ID=%s Type=%s User=%s",
		evt.ID,
		evt.Type,
		evt.UserID,
	)

	dlqEvent := event.DLQEvent{
		Event:             evt,
		OriginalTopic:     record.Topic,
		OriginalPartition: record.Partition,
		OriginalOffset:    record.Offset,
		RetryCount:        retryCount,
		FailureReason:     failureReason,
		FailedAt:          time.Now(),
	}

	value, err := json.Marshal(dlqEvent)
	if err != nil {
		return fmt.Errorf(
			"failed to marshal DLQ event: %w",
			err,
		)
	}

	log.Printf(
		"DEBUG: DLQ payload: %s",
		string(value),
	)

	dlqRecord := &kgo.Record{
		Topic: "user-events-dlq",
		Key:   record.Key,
		Value: value,
	}

	return client.ProduceSync(ctx, dlqRecord).FirstErr()
}
