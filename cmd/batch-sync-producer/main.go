package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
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
	batchSize      = 10
	produceTimeout = 10 * time.Second
	metricsAddr    = "127.0.0.1:9102"
)

type Message struct {
	ID        string    `json:"id"`
	Status    string    `json:"status"`
	Sequence  int       `json:"sequence"`
	CreatedAt time.Time `json:"createdAt"`
}

func main() {
	metricsWait := flag.Duration("metrics-wait", 30*time.Second, "how long to serve metrics after the batch")
	flag.Parse()

	if err := run(*metricsWait); err != nil {
		log.Fatal(err)
	}
}

func run(metricsWait time.Duration) (runErr error) {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	registry := prometheus.NewRegistry()

	p, err := producer2.NewProducer(producer2.Config{
		Brokers: []string{
			"localhost:19093",
			"localhost:19094",
			"localhost:19095",
		},
		Topic:              "transport-test",
		Acks:               kgo.LeaderAck(),
		Partitioner:        kgo.StickyKeyPartitioner(nil),
		DisableIdempotency: true,
	}, func(_ producer2.Config) prometheus.Registerer {
		return prometheus.WrapRegistererWith(
			prometheus.Labels{"producer": "transport-batch"},
			registry,
		)
	})
	if err != nil {
		return err
	}
	defer p.Close()

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))

	server := &http.Server{
		Addr:              metricsAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return fmt.Errorf("listen for metrics: %w", err)
	}
	defer listener.Close()

	metricsErrCh := make(chan error, 1)
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			metricsErrCh <- fmt.Errorf("serve metrics: %w", err)
		}
	}()

	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("shutdown metrics server: %w", err))
		}
	}()

	log.Printf("metrics available at http://%s/metrics", listener.Addr())

	messages := make([]producer2.Message, 0, batchSize)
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

		messages = append(messages, producer2.Message{
			Key:   []byte(message.ID),
			Value: value,
		})
	}

	produceCtx, produceCancel := context.WithTimeout(ctx, produceTimeout)
	start := time.Now()
	results := p.ProduceMany(produceCtx, messages)
	produceCancel()

	var resultErr error
	var delivered, failed int

	for _, result := range results {
		if result.Err != nil {
			failed++
			resultErr = errors.Join(
				resultErr,
				fmt.Errorf("produce message %s: %w", result.Record.Key, result.Err),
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

	timer := time.NewTimer(metricsWait)
	defer timer.Stop()

	select {
	case <-ctx.Done():
	case <-timer.C:
	case err := <-metricsErrCh:
		resultErr = errors.Join(resultErr, err)
	}

	return resultErr
}
