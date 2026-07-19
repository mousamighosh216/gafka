// creating kafka seperately is helping us by:
// - separating logic from main file thus if producer is to be changed we can do it without any hurdle 
// - testing easy
package producer
import (
	"context"
	"encoding/json"

	"gafka/internal/event"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Event struct -> JSON -> []byte -> Kafka Record -> consumer
// data conv to bytes for language independence 
type KafkaProducer struct {
	client *kgo.Client
}

func NewKafkaProducer(brokers []string) (*KafkaProducer, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...),)
	if err!=nil {
		return nil, err
	}
	return &KafkaProducer {
		client: client,
	}, nil
}

func (p *KafkaProducer) Publish(ctx context.Context, e event.Event) error {
	data, err:= json.Marshal(e)
	if err!=nil {
		return err
	}
	record := &kgo.Record{
		Topic:"user-events",
		Key: []byte(e.ID),
		Value: data,
	}
	return p.client.ProduceSync(ctx, record).FirstErr()
}

func (p *KafkaProducer) Close() error {
	p.client.Close()
	return nil
}

