package producer

import (
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Config struct {
	Name               string
	LogLevel           kgo.LogLevel
	Brokers            []string
	Topic              string
	Acks               kgo.Acks
	Partitioner        kgo.Partitioner
	DisableIdempotency bool
	DrainTimeout       time.Duration

	ProducerBatchMaxBytes int32
	MaxBufferedBytes      int
}
