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
	"sync/atomic"
	"syscall"
	"time"

	producer2 "github.com/PavelAgarkov/kafka-transport/internal/franz-go/producer"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	produceInterval = time.Second
	metricsAddr     = "127.0.0.1:9103"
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
		if err := metricsServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			metricsErrCh <- fmt.Errorf("serve metrics: %w", err)
		}
	}()

	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()

		if err := metricsServer.Shutdown(shutdownCtx); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("shutdown metrics server: %w", err))
		}
	}()

	p, err := producer2.NewAsyncProducer(producer2.Config{
		Brokers: []string{
			"localhost:19093",
			"localhost:19094",
			"localhost:19095",
		},
		Topic:              "transport-test",
		DisableIdempotency: true,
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
			prometheus.Labels{"producer": "transport-async"},
			registry,
		)
	})
	if err != nil {
		return err
	}

	var submitted uint64
	var delivered atomic.Uint64
	var failed atomic.Uint64

	defer func() {
		if err := p.Close(); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("close producer: %w", err))
		}

		log.Printf(
			"producer stopped: submitted=%d delivered=%d failed=%d",
			submitted,
			delivered.Load(),
			failed.Load(),
		)
	}()

	log.Printf("metrics available at http://%s/metrics", listener.Addr())

	ticker := time.NewTicker(produceInterval)
	defer ticker.Stop()

	runID := time.Now().UnixNano()
	deliveryCtx := context.WithoutCancel(ctx)
	deliveryErrCh := make(chan error, 1)

	callback := func(_ *kgo.Record, err error) {
		if err != nil {
			failed.Add(1)

			select {
			case deliveryErrCh <- err:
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

		case err := <-metricsErrCh:
			return err

		case err := <-deliveryErrCh:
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
			p.Produce(deliveryCtx, []byte(message.ID), value, callback)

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
