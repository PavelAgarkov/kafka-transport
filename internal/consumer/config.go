package consumer

import (
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Config struct {
	LogLevel       kgo.LogLevel
	Brokers        []string
	Topic          string
	GroupID        string
	RetryInterval  time.Duration
	HandlerTimeout time.Duration
	CommitInterval time.Duration

	BatchSize    int
	BatchTimeout time.Duration

	FetchMaxPartitionBytes int32
	FetchMaxBytes          int32
}
