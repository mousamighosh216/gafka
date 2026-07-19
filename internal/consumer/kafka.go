package consumer
import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

type KafkaConsumer struct {
	client *kgo.Client
}

func NewKafkaConsumer(brokers []string, groupID string, topics ...string,) (*KafkaConsumer, error){
	client, err:=kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(groupID), kgo.ConsumeTopics(topics...),)
	if err!=nil{
		return nil, err
	}
	return &KafkaConsumer{
		client: client,
	}, nil
}

func (c *KafkaConsumer) Poll(ctx context.Context) kgo.Fetches {
	return c.client.PollFetches(ctx)
}

func (c *KafkaConsumer) Close() {
	c.client.Close()
}