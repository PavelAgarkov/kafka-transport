package producer

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"github.com/twmb/franz-go/pkg/kgo"
)

type BatchSyncProducer struct {
	client *kgo.Client
}

func NewBatchSyncProducer(config Config) (*BatchSyncProducer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(config.Brokers...),
		kgo.DefaultProduceTopic(config.Topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowAutoTopicCreation(),
		kgo.RecordPartitioner(kgo.RoundRobinPartitioner()),

		kgo.WithLogger(
			kgo.BasicLogger(os.Stderr, kgo.LogLevelWarn, nil),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka batch producer: %w", err)
	}

	slog.Info(
		"kafka batch producer initialized",
		"brokers", config.Brokers,
		"topic", config.Topic,
	)

	return &BatchSyncProducer{
		client: client,
	}, nil
}

func (p *BatchSyncProducer) Produce(
	ctx context.Context,
	messages []Message,
) kgo.ProduceResults {
	records := make([]*kgo.Record, 0, len(messages))

	for _, message := range messages {
		records = append(records, &kgo.Record{
			Key:   message.Key,
			Value: message.Value,
		})
	}

	return p.client.ProduceSync(ctx, records...)
}

func (p *BatchSyncProducer) Close() {
	p.client.Close()

	slog.Info("kafka batch producer closed")
}
