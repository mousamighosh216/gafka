package main
import (
	"context"
	"encoding/json"
	"log"

	"gafka/internal/event"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	client, err := kgo.NewClient(kgo.SeedBrokers("localhost:9092") ,kgo.ConsumerGroup("analytics-group") ,kgo.ConsumeTopics("user-events") ,)
	if err!=nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx := context.Background()

	counts := make(map[string]map[string]int)

	for {
		fetches := client.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) >0 {
			for _,err := range errs {
				log.Println(err)
			}
			continue
		}
		fetches.EachRecord(func(record *kgo.Record){
			var evt event.Event
			if err := json.Unmarshal(record.Value, &evt); err != nil {
				log.Println("Failed to unmarshal:", err)
				return
			}
			if _, ok := counts[evt.UserID]; !ok {
    			counts[evt.UserID] = make(map[string]int)
			}
			counts[evt.UserID][evt.Type]++
			log.Printf("Current Counts: %+v\n", counts)
		
			if err := client.CommitRecords(ctx, record); err != nil {
				log.Println("Commit failed:", err)
				return
			}
		})
	}
}