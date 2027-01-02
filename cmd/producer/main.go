package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"net"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	producer2 "github.com/PavelAgarkov/kafka-transport/internal/franz-go/producer"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	produceInterval = time.Second
	produceTimeout  = 10 * time.Second
	batchInterval   = time.Second
	batchSize       = 10
	metricsAddr     = "127.0.0.1:9101"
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

func run() (runErr error) {
	ctx, cancel := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT,
		syscall.SIGTERM,
	)
	defer cancel()

	registry := prometheus.NewRegistry()

	p, err := producer2.NewProducer(producer2.Config{
		Name: "test.transport",
		Brokers: []string{
			"localhost:19093",
			"localhost:19094",
			"localhost:19095",
		},
		DisableIdempotency: true,
		Topic:              "transport-test",
		Acks:               kgo.LeaderAck(),
		//Partitioner:        kgo.StickyKeyPartitioner(nil),
		Partitioner: kgo.StickyKeyPartitioner(kgo.SaramaCompatHasher(
			func(key []byte) uint32 {
				h := fnv.New32a() // import "hash/fnv"
				_, _ = h.Write(key)
				return h.Sum32()
			},
		)),
	}, func(_ producer2.Config) prometheus.Registerer {
		return prometheus.WrapRegistererWith(
			prometheus.Labels{"producer": "transport"},
			registry,
		)
	})
	if err != nil {
		return err
	}
	defer p.Close()

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))

	metricsServer := &http.Server{
		Addr:              metricsAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	listener, err := net.Listen("tcp", metricsServer.Addr)
	if err != nil {
		return fmt.Errorf("listen for metrics: %w", err)
	}
	defer listener.Close()

	metricsErrCh := make(chan error, 1)
	go func() {
		metricsErrCh <- metricsServer.Serve(listener)
	}()

	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()

		if err := metricsServer.Shutdown(shutdownCtx); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("shutdown metrics server: %w", err))
		}
	}()

	log.Printf("metrics available at http://%s/metrics", listener.Addr())

	ticker := time.NewTicker(produceInterval)
	defer ticker.Stop()

	var sequence uint64
	runID := time.Now().UnixNano()

	defer func() {
		log.Printf("single producer stopped, messages sent: %d", sequence)
	}()

	batchCtx, stopBatch := context.WithCancel(ctx)
	batchDone := make(chan struct{})

	go func() {
		defer close(batchDone)
		runBatchProducer(batchCtx, p, runID)
	}()

	defer func() {
		stopBatch()
		<-batchDone
	}()

	for {
		select {
		case <-ctx.Done():
			return nil

		case err := <-metricsErrCh:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return fmt.Errorf("serve metrics: %w", err)

		case <-ticker.C:
			//default:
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
				log.Println("failed to marshal message:", err)
				continue
			}

			if ctx.Err() != nil {
				return nil
			}
			if err := produce(ctx, p, message.ID, value); err != nil {
				log.Println("failed to produce message:", err)
				continue
			}

			sequence++
			if sequence%100 == 0 {
				log.Printf("single messages sent: %d", sequence)
			}
		}
	}
}

func produce(
	ctx context.Context,
	p *producer2.Producer,
	key string,
	value []byte,
) error {
	produceCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx),
		produceTimeout,
	)
	defer cancel()

	return p.Produce(produceCtx, []byte(key), value)
}

func runBatchProducer(ctx context.Context, p *producer2.Producer, runID int64) {
	ticker := time.NewTicker(batchInterval)
	defer ticker.Stop()

	var sequence uint64

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			//default:
		}

		if ctx.Err() != nil {
			return
		}

		messages := make([]producer2.Message, 0, batchSize)

		for i := 0; i < batchSize; i++ {
			sequence++

			message := Message{
				ID:        fmt.Sprintf("car-batch-%d-%d", runID, sequence),
				Status:    "ACTIVE",
				Sequence:  sequence,
				CreatedAt: time.Now().UTC(),
			}

			value, err := json.Marshal(message)
			if err != nil {
				log.Printf("marshal batch message %s: %v", message.ID, err)
				continue
			}

			messages = append(messages, producer2.Message{
				Key:   []byte(message.ID),
				Value: value,
			})
		}

		if ctx.Err() != nil {
			return
		}
		if len(messages) == 0 {
			continue
		}

		produceCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			produceTimeout,
		)
		results := p.ProduceMany(produceCtx, messages)
		cancel()

		var delivered, failed int
		for _, result := range results {
			if result.Err != nil {
				failed++
				log.Printf("produce batch message %s: %v", result.Record.Key, result.Err)
				continue
			}
			delivered++
		}

		log.Printf("batch completed: delivered=%d failed=%d", delivered, failed)
	}
}
