package producer

import "github.com/twmb/franz-go/pkg/kgo"

type Config struct {
	Brokers            []string
	Topic              string
	Acks               kgo.Acks
	Partitioner        kgo.Partitioner
	DisableIdempotency bool
}
