package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/PavelAgarkov/kafka-transport/internal/producer"
)

const (
	produceInterval = 1000 * time.Millisecond
	produceTimeout  = 10 * time.Second
)

type Message struct {
	ID        string    `json:"id"`
	Status    string    `json:"status"`
	Sequence  uint64    `json:"sequence"`
	CreatedAt time.Time `json:"createdAt"`
}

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

	p, err := producer.NewProducer(producer.Config{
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

	ticker := time.NewTicker(produceInterval)
	defer ticker.Stop()

	var sequence uint64

	runID := time.Now().UnixNano()

	defer func() {
		log.Printf("producer stopped, messages sent: %d", sequence)
	}()

	for {
		select {
		case <-ctx.Done():
			return nil

		case <-ticker.C:
			if ctx.Err() != nil {
				return nil
			}

			message := Message{
				ID:        fmt.Sprintf("car-%d-%d", runID, sequence+1),
				Status:    "ACTIVE",
				Sequence:  sequence + 1,
				CreatedAt: time.Now().UTC(),
			}

			value, err := json.Marshal(message)
			if err != nil {
				return fmt.Errorf("marshal message: %w", err)
			}

			if err := produce(ctx, p, message.ID, value); err != nil {
				return err
			}

			sequence++

			if sequence%100 == 0 {
				log.Printf("messages sent: %d", sequence)
			}
		}
	}
}

func produce(
	ctx context.Context,
	p *producer.Producer,
	key string,
	value []byte,
) error {
	produceCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx),
		produceTimeout,
	)
	defer cancel()

	return p.Produce(
		produceCtx,
		[]byte(key),
		value,
	)
}
