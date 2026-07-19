package main
import (
	"context"
	"encoding/json"
	"log"

	"gafka/internal/event"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	client, err := kgo.NewClient(kgo.SeedBrokers("localhost:9092") ,kgo.ConsumerGroup("audit-group") ,kgo.ConsumeTopics("user-events") ,)
	if err!=nil {
		log.Fatal(err)
	}
	defer client.Close()

	log.Println("Audit consumer started...")
	ctx := context.Background()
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

			if err := json.Unmarshal(record.Value, &evt); err != nil {
				log.Println("Failed to unmarshal:", err)
				return
			}

			log.Printf(
    		"Partition=%d Offset=%d Key=%s EventID=%s User=%s",
    		record.Partition,
    		record.Offset,
    		string(record.Key),
    		evt.ID,
    		evt.UserID,
			)
		})
	}
}