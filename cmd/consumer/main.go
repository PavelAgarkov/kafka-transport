package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	consumer2 "github.com/PavelAgarkov/kafka-transport/internal/franz-go/consumer"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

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
		GroupID:        "transport-manual-consumer",
		RetryInterval:  3 * time.Second,
		HandlerTimeout: 10 * time.Second,
	}

	consumerList := make([]*consumer2.Consumer, consumerCount)
	for i := 0; i < consumerCount; i++ {
		con, err := consumer2.NewConsumer(config, consumer2.AdaptSingleHandler(handle), restartInterval, consumer2.Async)
		if err != nil {
			return fmt.Errorf("create consumer %d: %w", i, err)
		}
		consumerList[i] = con
	}

	registry := prometheus.NewRegistry()

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))

	metricsServer := &http.Server{
		Addr:              "127.0.0.1:9100",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	listener, err := net.Listen("tcp", metricsServer.Addr)
	if err != nil {
		return fmt.Errorf("listen for metrics: %w", err)
	}
	defer listener.Close()

	supervisor := consumer2.NewSupervisor(func(config consumer2.Config, mode string, workerID int) prometheus.Registerer {
		return prometheus.WrapRegistererWith(
			prometheus.Labels{
				"consumer_group": config.GroupID,
				"consumer_mode":  mode,
				"worker":         strconv.Itoa(workerID),
			},
			registry,
		)
	})
	if err := supervisor.StartConsumers(ctx, consumerList); err != nil {
		return fmt.Errorf("start consumers: %w", err)
	}

	metricsErrCh := make(chan error, 1)
	go func() {
		metricsErrCh <- metricsServer.Serve(listener)
	}()

	log.Printf("metrics available at http://%s/metrics", listener.Addr())

	var runErr error
	select {
	case <-ctx.Done():
	case err := <-metricsErrCh:
		if !errors.Is(err, http.ErrServerClosed) {
			runErr = fmt.Errorf("serve metrics: %w", err)
		}
	}

	if err := supervisor.StopConsumers(consumerList); err != nil {
		runErr = errors.Join(runErr, fmt.Errorf("stop consumers: %w", err))
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()

	if err := metricsServer.Shutdown(shutdownCtx); err != nil {
		runErr = errors.Join(runErr, fmt.Errorf("shutdown metrics server: %w", err))
	}

	return runErr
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
