package producer

import (
	"context"
	"fmt"
	"os"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Producer struct {
	client *kgo.Client
}

func NewProducer(config Config) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(config.Brokers...),
		kgo.DefaultProduceTopic(config.Topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowAutoTopicCreation(),
		kgo.RecordPartitioner(kgo.RoundRobinPartitioner()),

		kgo.WithLogger(
			kgo.BasicLogger(os.Stderr, kgo.LogLevelDebug, nil),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}

	return &Producer{
		client: client,
	}, nil
}

func (p *Producer) Produce(
	ctx context.Context,
	key []byte,
	value []byte,
) error {
	record := &kgo.Record{
		Key:   key,
		Value: value,
	}

	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("produce kafka message: %w", err)
	}

	return nil
}

func (p *Producer) Close() {
	p.client.Close()
}
