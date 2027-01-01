package producer

import (
	"context"
	"fmt"
	"os"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kprom"
)

type Producer struct {
	client *kgo.Client
}

type RegistererFactory func(config Config) prometheus.Registerer

func NewProducer(config Config, factory RegistererFactory) (*Producer, error) {
	if config.Partitioner == nil {
		config.Partitioner = kgo.RoundRobinPartitioner()
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(config.Brokers...),
		kgo.DefaultProduceTopic(config.Topic),
		kgo.RequiredAcks(config.Acks),
		kgo.AllowAutoTopicCreation(),
		kgo.RecordPartitioner(config.Partitioner),
		kgo.WithLogger(kgo.BasicLogger(os.Stderr, kgo.LogLevelDebug, nil)),
	}

	if config.DisableIdempotency {
		opts = append(opts, kgo.DisableIdempotentWrite())
	}

	if factory != nil {
		if registerer := factory(config); registerer != nil {
			metrics := kprom.NewMetrics("kafka", kprom.Registerer(registerer))
			opts = append(opts, kgo.WithHooks(metrics))
		}
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}

	return &Producer{client: client}, nil
}

func (p *Producer) Produce(ctx context.Context, key []byte, value []byte) error {
	record := &kgo.Record{
		Key:   key,
		Value: value,
	}

	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("produce kafka message: %w", err)
	}

	return nil
}

func (p *Producer) ProduceMany(ctx context.Context, messages []Message) kgo.ProduceResults {
	records := make([]*kgo.Record, 0, len(messages))

	for _, message := range messages {
		records = append(records, &kgo.Record{
			Key:   message.Key,
			Value: message.Value,
		})
	}

	return p.client.ProduceSync(ctx, records...)
}

func (p *Producer) Close() {
	p.client.Close()
}
