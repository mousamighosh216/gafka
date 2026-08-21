package main

import (
	"context"
	"encoding/json"
	"log"

	"gafka/internal/event"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	client, err := kgo.NewClient(
		kgo.SeedBrokers("localhost:9092"),
		kgo.ConsumerGroup("dlq-group"),
		kgo.ConsumeTopics("user-events-dlq"),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx := context.Background()

	log.Println("DLQ consumer started...")

	for {
		fetches := client.PollFetches(ctx)

		if errs := fetches.Errors(); len(errs) > 0 {
			for _, err := range errs {
				log.Println("Kafka error:", err)
			}
			continue
		}

		fetches.EachRecord(func(record *kgo.Record) {
			var dlqEvent event.DLQEvent

			if err := json.Unmarshal(record.Value, &dlqEvent); err != nil {
				log.Println("Failed to unmarshal DLQ event:", err)
				return
			}

			log.Printf(
				"DLQ Event: ID=%s Topic=%s Partition=%d Offset=%d Retries=%d Reason=%s",
				dlqEvent.Event.ID,
				dlqEvent.OriginalTopic,
				dlqEvent.OriginalPartition,
				dlqEvent.OriginalOffset,
				dlqEvent.RetryCount,
				dlqEvent.FailureReason,
			)

			if err := client.CommitRecords(ctx, record); err != nil {
				log.Println("Commit failed:", err)
				return
			}
		})
	}
}
