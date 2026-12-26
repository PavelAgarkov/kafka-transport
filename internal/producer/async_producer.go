package producer

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type DeliveryCallback func(record *kgo.Record, err error)

type AsyncProducer struct {
	client *kgo.Client

	pending sync.WaitGroup

	mu       sync.Mutex
	firstErr error
}

func NewAsyncProducer(config Config) (*AsyncProducer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(config.Brokers...),
		kgo.DefaultProduceTopic(config.Topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowAutoTopicCreation(),

		kgo.ProducerLinger(5*time.Millisecond),
		kgo.MaxBufferedRecords(10000),
		kgo.RecordDeliveryTimeout(30*time.Second),

		kgo.WithLogger(
			kgo.BasicLogger(os.Stderr, kgo.LogLevelDebug, nil),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka async producer: %w", err)
	}

	return &AsyncProducer{
		client: client,
	}, nil
}

func (p *AsyncProducer) Produce(
	ctx context.Context,
	key []byte,
	value []byte,
	callback DeliveryCallback,
) {
	record := &kgo.Record{
		Key:   key,
		Value: value,
	}

	p.pending.Add(1)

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
	if p.firstErr == nil {
		p.firstErr = err
	}
}

func (p *AsyncProducer) Drain(ctx context.Context) error {
	if err := p.client.Flush(ctx); err != nil {
		return fmt.Errorf("flush kafka producer: %w", err)
	}

	p.pending.Wait()

	if p.firstErr != nil {
		return fmt.Errorf("kafka delivery failed: %w", p.firstErr)
	}

	return nil
}

func (p *AsyncProducer) Close() error {
	defer p.client.Close()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
	)
	defer cancel()

	return p.Drain(ctx)
}
