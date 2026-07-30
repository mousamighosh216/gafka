package main
import (
	"context"
	"encoding/json"
	"log"

	"gafka/internal/event"
	"gafka/internal/db"

	"github.com/twmb/franz-go/pkg/kgo"
)

//by default offsets are managed inside audit-group

func main() {
	client, err := kgo.NewClient(kgo.SeedBrokers("localhost:9092") ,kgo.ConsumerGroup("audit-group") ,kgo.ConsumeTopics("user-events") ,)
	if err!=nil {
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

			if err := json.Unmarshal(record.Value, &evt); err != nil {
				log.Println("failed to unmarshal:", err)
				return
			}

			if err := store.InsertAuditLog(ctx, evt); err != nil {
				log.Println("failed to save audit log:", err)
				return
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