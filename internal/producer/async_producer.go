package producer

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kprom"
)

const (
	asyncProducerMode = "async"
)

type DeliveryCallback func(record *kgo.Record, err error)

type AsyncProducer struct {
	config Config
	client *kgo.Client

	firstErr error
	mu       sync.Mutex
	closed   bool
	pending  sync.WaitGroup
}

func NewAsyncProducer(config Config, factory RegistererFactory, hooks ...kgo.Hook) (*AsyncProducer, error) {
	if config.Partitioner == nil {
		config.Partitioner = kgo.RoundRobinPartitioner()
	}

	if config.DrainTimeout == 0 {
		config.DrainTimeout = 30 * time.Second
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

	prefix := producerPrefix(config.Name, asyncProducerMode)
	opts := []kgo.Opt{
		kgo.ProducerBatchMaxBytes(config.ProducerBatchMaxBytes),
		kgo.MaxBufferedBytes(config.MaxBufferedBytes),
		kgo.SeedBrokers(config.Brokers...),
		kgo.DefaultProduceTopic(config.Topic),
		kgo.RequiredAcks(config.Acks),
		kgo.AllowAutoTopicCreation(),
		kgo.RecordPartitioner(config.Partitioner),

		kgo.ProducerLinger(5 * time.Millisecond),
		kgo.MaxBufferedRecords(10000),
		kgo.RecordDeliveryTimeout(30 * time.Second),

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
		return nil, fmt.Errorf("create kafka async producer: %w", err)
	}

	return &AsyncProducer{client: client, config: config}, nil
}

func (p *AsyncProducer) Produce(ctx context.Context, key, value []byte, callback DeliveryCallback) {
	p.ProduceTo(ctx, "", key, value, callback)
}

func (p *AsyncProducer) ProduceTo(ctx context.Context, topic string, key, value []byte, callback DeliveryCallback) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		if callback != nil {
			callback(nil, fmt.Errorf("kafka producer is closed"))
		}
		return
	}
	p.pending.Add(1)
	p.mu.Unlock()

	record := &kgo.Record{
		Topic: topic,
		Key:   key,
		Value: value,
	}

	p.client.Produce(ctx, record, func(r *kgo.Record, err error) {
		defer p.pending.Done()

		if err != nil {
			p.storeError(err)
		}
		if callback != nil {
			callback(r, err)
		}
	})
}

func (p *AsyncProducer) storeError(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.firstErr == nil {
		p.firstErr = err
	}
}

func (p *AsyncProducer) drain(ctx context.Context) {
	if err := p.client.Flush(ctx); err != nil {
		slog.ErrorContext(ctx, "failed to flush kafka producer", "error", err)
	}

	p.pending.Wait()

	p.mu.Lock()
	err := p.firstErr
	p.mu.Unlock()

	if err != nil {
		slog.ErrorContext(ctx, "kafka producer encountered errors during delivery", "error", err)
	}
}

func (p *AsyncProducer) setClosed() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.closed = true
}

func (p *AsyncProducer) Close() error {
	defer p.client.Close()

	p.setClosed()

	ctx, cancel := context.WithTimeout(context.Background(), p.config.DrainTimeout)
	defer cancel()

	p.drain(ctx)

	return nil
}
