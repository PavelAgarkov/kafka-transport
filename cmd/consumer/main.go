package main

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"os/signal"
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
		GroupID:        "transport-manual-consumer",
		RetryInterval:  3 * time.Second,
		HandlerTimeout: 10 * time.Second,
	}

	consumerList := make([]*consumer.Consumer, consumerCount)
	for i := 0; i < consumerCount; i++ {
		con, err := consumer.NewConsumer(config, consumer.AdaptSingleHandler(handle), restartInterval, consumer.Async)
		if err != nil {
			return fmt.Errorf("create consumer %d: %w", i, err)
		}
		consumerList[i] = con
	}

	supervisor := consumer.NewSupervisor()

	err := supervisor.StartConsumers(ctx, consumerList)
	if err != nil {
		return fmt.Errorf("start consumers: %w", err)
	}

	//time.Sleep(5 * time.Second)
	//
	//err = supervisor.StopConsumers(consumerList)
	//if err != nil {
	//	return fmt.Errorf("stop consumers: %w", err)
	//}
	//
	////time.Sleep(5 * time.Second) // Wait for consumers to finish processing
	//
	//err = supervisor.StartConsumers(ctx, consumerList)
	//if err != nil {
	//	return fmt.Errorf("start consumers: %w", err)
	//}
	//
	//time.Sleep(5 * time.Second)
	//
	//err = supervisor.StopConsumers(consumerList)
	//if err != nil {
	//	return fmt.Errorf("stop consumers: %w", err)
	//}
	//
	////time.Sleep(5 * time.Second) // Wait for consumers to finish processing
	//
	//err = supervisor.StartConsumers(ctx, consumerList)
	//if err != nil {
	//	return fmt.Errorf("start consumers: %w", err)
	//}
	//
	//time.Sleep(5 * time.Second)

	<-ctx.Done() // Wait for termination signal

	err = supervisor.StopConsumers(consumerList)
	if err != nil {
		return fmt.Errorf("stop consumers: %w", err)
	}

	return nil
}

func handle(ctx context.Context, record *kgo.Record) error {
	log.Printf(
		"processing started partition=%d offset=%d",
		record.Partition,
		record.Offset,
	)

	time.Sleep(2 * time.Second)

	if rand.IntN(100) < 20 {
		panic("panic for testing")
	}

	log.Printf(
		"processing finished partition=%d offset=%d",
		record.Partition,
		record.Offset,
	)

	return nil
}
