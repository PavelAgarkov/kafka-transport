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
	consumer2 "github.com/PavelAgarkov/kafka-transport/internal/franz-go/consumer"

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

	config := consumer2.Config{
		Brokers: []string{
			"localhost:19093",
			"localhost:19094",
			"localhost:19095",
		},
		Topic:          "transport-test",
		GroupID:        "transport-async-consumer",
		RetryInterval:  3 * time.Second,
		HandlerTimeout: 10 * time.Second,
		CommitInterval: time.Second,
	}

	var wg sync.WaitGroup

	errCh := make(chan error, consumerCount)

	for i := 0; i < consumerCount; i++ {
		wg.Go(func() {
			log.Printf("starting consumer supervisor %d", i)

			err := consumer.RunAsyncConsumer(
				ctx,
				config,
				handle,
				restartInterval,
			)
			if err != nil {
				errCh <- fmt.Errorf(
					"consumer supervisor %d: %w",
					i,
					err,
				)

				cancel()
			}

			log.Printf("consumer supervisor %d stopped", i)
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

func handle(ctx context.Context, record *kgo.Record) error {
	log.Printf(
		"async consumer topic=%s partition=%d offset=%d key=%s value=%s",
		record.Topic,
		record.Partition,
		record.Offset,
		record.Key,
		record.Value,
	)

	return nil
}
