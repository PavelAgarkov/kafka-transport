package producer

import (
	"context"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
)

type AsyncWriter interface {
	Produce(ctx context.Context, key []byte, value []byte, callback DeliveryCallback)
	ProduceTo(ctx context.Context, topic string, key, value []byte, callback DeliveryCallback)
	Close() error
}

type SyncWriter interface {
	Produce(ctx context.Context, key []byte, value []byte) error
	ProduceTo(ctx context.Context, topic string, key, value []byte) error
	ProduceMany(ctx context.Context, messages []Message) kgo.ProduceResults
	ProduceManyTo(ctx context.Context, topic string, messages []Message) kgo.ProduceResults
	Close()
}

type RegistererFactory func(config Config) prometheus.Registerer

func producerPrefix(name, mode string) string {
	return fmt.Sprintf("[kafka producer=%s mode=%s]", name, mode)
}
