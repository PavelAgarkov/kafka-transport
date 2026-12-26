package consumer

import "time"

type Config struct {
	Brokers        []string
	Topic          string
	GroupID        string
	RetryInterval  time.Duration
	HandlerTimeout time.Duration
	CommitInterval time.Duration

	BatchSize    int
	BatchTimeout time.Duration
}
