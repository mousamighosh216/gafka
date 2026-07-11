package main
import (
	"context"
	"encoding/json"
	"log"

	"gafka/internal/event"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	client, err := kgo.NewClient(kgo.SeedBrokers("localhost:9092"),kgo.ConsumeTopics("user-events"),)
	if err!=nil {
		log.Fatal(err)
	}
	defer client.Close()

	log.Println("Audit consumer started...")
	for {
		fetches := client.PollFetches(context.Background())
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, err := range errs {
				log.Println(err)
			}
			continue
		}
		fetches.EachRecord(func(record *kgo.Record) {
			var evt event.Event

			if err := json.Unmarshal(record.Value, &evt); err != nil {
				log.Println("Failed to unmarshal:", err)
				return
			}

			log.Printf(
				"Received Event -> ID:%s Type:%s User:%s ClientTime:%s ServerTime:%s\n",
				evt.ID,
				evt.Type,
				evt.UserID,
				evt.ClientTimestamp,
				evt.ServerTimestamp,
			)
		})
	}
}