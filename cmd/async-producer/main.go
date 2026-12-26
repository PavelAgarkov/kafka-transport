package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/PavelAgarkov/kafka-transport/internal/producer"

	"github.com/twmb/franz-go/pkg/kgo"
)

const produceInterval = 1000 * time.Millisecond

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

func run() (runErr error) {
	ctx, cancel := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT,
		syscall.SIGTERM,
	)
	defer cancel()

	p, err := producer.NewAsyncProducer(producer.Config{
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

	var submitted uint64
	var delivered atomic.Uint64
	var failed atomic.Uint64

	defer func() {
		if err := p.Close(); err != nil {
			runErr = errors.Join(
				runErr,
				fmt.Errorf("close producer: %w", err),
			)
		}

		log.Printf(
			"producer stopped: submitted=%d delivered=%d failed=%d",
			submitted,
			delivered.Load(),
			failed.Load(),
		)
	}()

	ticker := time.NewTicker(produceInterval)
	defer ticker.Stop()

	runID := time.Now().UnixNano()

	deliveryCtx := context.WithoutCancel(ctx)

	errCh := make(chan error, 1)

	callback := func(record *kgo.Record, err error) {
		if err != nil {
			failed.Add(1)

			select {
			case errCh <- err:
			default:
			}

			return
		}

		delivered.Add(1)
	}

	for {
		select {
		case <-ctx.Done():
			return nil

		case err := <-errCh:
			return fmt.Errorf("kafka delivery failed: %w", err)

		case <-ticker.C:
			if ctx.Err() != nil {
				return nil
			}

			message := Message{
				ID:        fmt.Sprintf("car-%d-%d", runID, submitted+1),
				Status:    "ACTIVE",
				Sequence:  submitted + 1,
				CreatedAt: time.Now().UTC(),
			}

			value, err := json.Marshal(message)
			if err != nil {
				return fmt.Errorf("marshal message: %w", err)
			}

			submitted++

			p.Produce(
				deliveryCtx,
				[]byte(message.ID),
				value,
				callback,
			)

			if submitted%100 == 0 {
				log.Printf(
					"submitted=%d delivered=%d failed=%d",
					submitted,
					delivered.Load(),
					failed.Load(),
				)
			}
		}
	}
}
