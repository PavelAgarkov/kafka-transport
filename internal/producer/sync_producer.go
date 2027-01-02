package producer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kprom"
)

const (
	syncProducerMode = "sync"
)

var ErrProducerClosed = errors.New("kafka producer is closed")

type Producer struct {
	config Config
	client *kgo.Client

	mu      sync.Mutex
	closed  bool
	pending sync.WaitGroup
}

func NewProducer(
	config Config,
	factory RegistererFactory,
	hooks ...kgo.Hook,
) (*Producer, error) {
	if config.Partitioner == nil {
		config.Partitioner = kgo.RoundRobinPartitioner()
	}

	if config.ProducerBatchMaxBytes <= 0 {
		config.ProducerBatchMaxBytes = 1024 * 1024 // 1 MiB
	}

	if config.MaxBufferedBytes <= 0 {
		config.MaxBufferedBytes = 10 * 1024 * 1024 // 10 MiB
	}

	if config.LogLevel <= 0 {
		config.LogLevel = kgo.LogLevelInfo
	}

	prefix := producerPrefix(config.Name, syncProducerMode)
	opts := []kgo.Opt{
		kgo.ProducerBatchMaxBytes(config.ProducerBatchMaxBytes),
		kgo.MaxBufferedBytes(config.MaxBufferedBytes),
		kgo.SeedBrokers(config.Brokers...),
		kgo.DefaultProduceTopic(config.Topic),
		kgo.RequiredAcks(config.Acks),
		kgo.AllowAutoTopicCreation(),
		kgo.RecordPartitioner(config.Partitioner),
		kgo.WithLogger(kgo.BasicLogger(os.Stderr, config.LogLevel, func() string { return prefix })),
	}

	if config.DisableIdempotency {
		opts = append(opts, kgo.DisableIdempotentWrite())
	}

	allHooks := make([]kgo.Hook, 0, len(hooks)+1)
	if factory != nil {
		if registerer := factory(config); registerer != nil {
			allHooks = append(allHooks, kprom.NewMetrics("kafka", kprom.Registerer(registerer)))
		}
	}
	allHooks = append(allHooks, hooks...)

	if len(allHooks) > 0 {
		opts = append(opts, kgo.WithHooks(allHooks...))
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}

	return &Producer{config: config, client: client}, nil
}

func (p *Producer) beginProduce(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrProducerClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	p.pending.Add(1)
	return nil
}

func (p *Producer) Produce(ctx context.Context, key, value []byte) error {
	return p.ProduceTo(ctx, "", key, value)
}

func (p *Producer) ProduceTo(ctx context.Context, topic string, key, value []byte) error {
	if err := p.beginProduce(ctx); err != nil {
		return err
	}
	defer p.pending.Done()

	record := &kgo.Record{
		Topic: topic,
		Key:   key,
		Value: value,
	}

	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("produce kafka message: %w", err)
	}

	return nil
}

func (p *Producer) ProduceMany(ctx context.Context, messages []Message) kgo.ProduceResults {
	return p.ProduceManyTo(ctx, "", messages)
}

func (p *Producer) ProduceManyTo(ctx context.Context, topic string, messages []Message) kgo.ProduceResults {
	records := make([]*kgo.Record, 0, len(messages))
	for _, message := range messages {
		records = append(records, &kgo.Record{
			Topic: topic,
			Key:   message.Key,
			Value: message.Value,
		})
	}

	if err := p.beginProduce(ctx); err != nil {
		results := make(kgo.ProduceResults, len(records))
		for i, record := range records {
			results[i] = kgo.ProduceResult{Record: record, Err: err}
		}
		return results
	}
	defer p.pending.Done()

	return p.client.ProduceSync(ctx, records...)
}

func (p *Producer) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.mu.Unlock()

	p.pending.Wait()
	p.client.Close()
}
