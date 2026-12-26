package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/PavelAgarkov/kafka-transport/internal/producer"
)

const batchSize = 10

type Message struct {
	ID        string    `json:"id"`
	Status    string    `json:"status"`
	Sequence  int       `json:"sequence"`
	CreatedAt time.Time `json:"createdAt"`
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	p, err := producer.NewBatchSyncProducer(producer.Config{
		Brokers: []string{
			"localhost:19093",
			"localhost:19094",
			"localhost:19095",
		},
		Topic: "transport-test",
	})
	if err != nil {
		return err
	}

	defer p.Close()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	messages := make([]producer.Message, 0, batchSize)

	runID := time.Now().UnixNano()

	for i := 1; i <= batchSize; i++ {
		message := Message{
			ID:        fmt.Sprintf("car-%d-%d", runID, i),
			Status:    "ACTIVE",
			Sequence:  i,
			CreatedAt: time.Now().UTC(),
		}

		value, err := json.Marshal(message)
		if err != nil {
			return fmt.Errorf("marshal message: %w", err)
		}

		messages = append(messages, producer.Message{
			Key:   []byte(message.ID),
			Value: value,
		})
	}

	start := time.Now()

	results := p.Produce(ctx, messages)

	var resultErr error
	var delivered, failed int

	for _, result := range results {
		if result.Err != nil {
			failed++

			resultErr = errors.Join(
				resultErr,
				fmt.Errorf(
					"produce message %s: %w",
					result.Record.Key,
					result.Err,
				),
			)

			continue
		}

		delivered++

		log.Printf(
			"delivered: topic=%s partition=%d offset=%d key=%s",
			result.Record.Topic,
			result.Record.Partition,
			result.Record.Offset,
			result.Record.Key,
		)
	}

	log.Printf(
		"batch completed: total=%d delivered=%d failed=%d duration=%s",
		len(messages),
		delivered,
		failed,
		time.Since(start),
	)

	return resultErr
}
