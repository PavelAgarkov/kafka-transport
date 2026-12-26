package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/PavelAgarkov/kafka-transport/internal/consumer"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	consumerCount   = 6
	restartInterval = 5 * time.Second
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT,
		syscall.SIGTERM,
	)
	defer cancel()

	config := consumer.Config{
		Brokers: []string{
			"localhost:19093",
			"localhost:19094",
			"localhost:19095",
		},
		Topic:          "transport-test",
		GroupID:        "transport-async-batch-consumer",
		RetryInterval:  3 * time.Second,
		HandlerTimeout: 10 * time.Second,
		CommitInterval: time.Second,
		BatchSize:      100,
		BatchTimeout:   15 * time.Second,
	}

	var wg sync.WaitGroup

	errCh := make(chan error, consumerCount)

	for i := 0; i < consumerCount; i++ {
		wg.Go(func() {
			log.Printf(
				"starting async batch consumer supervisor %d",
				i,
			)

			err := consumer.RunAsyncBatchConsumer(
				ctx,
				config,
				handle,
				restartInterval,
			)
			if err != nil {
				errCh <- fmt.Errorf(
					"async batch consumer supervisor %d: %w",
					i,
					err,
				)

				cancel()
			}

			log.Printf(
				"async batch consumer supervisor %d stopped",
				i,
			)
		})
	}

	wg.Wait()
	close(errCh)

	var result error

	for err := range errCh {
		result = errors.Join(result, err)
	}

	return result
}

func handle(ctx context.Context, records []*kgo.Record) error {
	if len(records) == 0 {
		return nil
	}

	first := records[0]
	last := records[len(records)-1]

	log.Printf(
		"async batch consumer topic=%s partition=%d batchSize=%d firstOffset=%d lastOffset=%d",
		first.Topic,
		first.Partition,
		len(records),
		first.Offset,
		last.Offset,
	)

	return nil
}
