package consumer

import (
	"time"
)

type Config struct {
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
	//kgo.FetchMaxPartitionBytes(1 * MiB),
	//kgo.FetchMaxBytes(8 * MiB),
}
