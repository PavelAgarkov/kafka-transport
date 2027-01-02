package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	asyncSingleCommitMode = "async-single-commit"
)

type AsyncCommitReader struct {
	client         *kgo.Client
	handler        Handler
	retryInterval  time.Duration
	handlerTimeout time.Duration
}

func NewAsyncCommitReader(config Config, workerID int, handler Handler, hooks ...kgo.Hook) (*AsyncCommitReader, error) {
	if config.RetryInterval <= 0 {
		config.RetryInterval = 3 * time.Second
	}

	if config.HandlerTimeout <= 0 {
		config.HandlerTimeout = 10 * time.Second
	}

	if config.CommitInterval <= 0 {
		config.CommitInterval = time.Second
	}

	if config.FetchMaxPartitionBytes <= 0 {
		config.FetchMaxPartitionBytes = 10 * 1024 * 1024 // 10 MB
	}

	if config.FetchMaxBytes <= 0 {
		config.FetchMaxBytes = 50 * 1024 * 1024 // 50 MB
	}

	if config.LogLevel <= 0 {
		config.LogLevel = kgo.LogLevelInfo
	}

	prefix := readerPrefix(asyncSingleCommitMode, config.GroupID, workerID)
	client, err := kgo.NewClient(
		kgo.FetchMaxPartitionBytes(config.FetchMaxPartitionBytes),
		kgo.FetchMaxBytes(config.FetchMaxBytes),
		kgo.WithHooks(hooks...),
		kgo.SeedBrokers(config.Brokers...),
		kgo.ConsumeTopics(config.Topic),
		kgo.ConsumerGroup(config.GroupID),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),

		kgo.AutoCommitMarks(),
		kgo.AutoCommitInterval(config.CommitInterval),

		kgo.BlockRebalanceOnPoll(),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),

		kgo.WithLogger(
			kgo.BasicLogger(os.Stderr, config.LogLevel, func() string { return prefix }),
		),

		kgo.OnPartitionsAssigned(func(
			ctx context.Context,
			_ *kgo.Client,
			partitions map[string][]int32,
		) {
			slog.InfoContext(ctx, "kafka partitions assigned", "partitions", partitions)
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}

	return &AsyncCommitReader{
		client:         client,
		handler:        handler,
		retryInterval:  config.RetryInterval,
		handlerTimeout: config.HandlerTimeout,
	}, nil
}

func (c *AsyncCommitReader) Start(ctx context.Context) error {
	slog.InfoContext(ctx, "starting async commit reader")

	for {
		if ctx.Err() != nil {
			return nil
		}

		retry, err := c.consume(ctx)
		if err != nil {
			return err
		}

		if retry {
			select {
			case <-ctx.Done():
				return nil

			case <-time.After(c.retryInterval):
			}
		}
	}
}

func (c *AsyncCommitReader) consume(ctx context.Context) (bool, error) {
	fetches := c.client.PollRecords(ctx, 1)

	defer c.client.AllowRebalance()

	retryFetch := false

	for _, fetchErr := range fetches.Errors() {
		err := fetchErr.Err

		var dataLoss *kgo.ErrDataLoss
		switch {
		case ctx.Err() != nil && errors.Is(err, ctx.Err()):
			continue

		case errors.As(err, &dataLoss):
			slog.ErrorContext(
				ctx,
				"kafka data loss detected",
				"topic", fetchErr.Topic,
				"partition", fetchErr.Partition,
				"error", err,
			)

		case isRetryableError(err):
			retryFetch = true

			slog.WarnContext(
				ctx,
				"temporary kafka fetch error",
				"topic", fetchErr.Topic,
				"partition", fetchErr.Partition,
				"error", err,
			)

		default:
			return false, fmt.Errorf("fetch kafka messages: %w", err)
		}
	}

	iter := fetches.RecordIter()

	if iter.Done() {
		return retryFetch, nil
	}

	record := iter.Next()

	if err := c.handle(ctx, []*kgo.Record{record}); err != nil {
		slog.ErrorContext(
			ctx,
			"kafka message processing failed",
			"topic", record.Topic,
			"partition", record.Partition,
			"offset", record.Offset,
			"error", err,
		)

		c.resetOffset(record)

		return true, nil
	}

	c.client.MarkCommitRecords(record)

	return false, nil
}

func (c *AsyncCommitReader) handle(ctx context.Context, records []*kgo.Record) (handlerErr error) {
	handlerCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.handlerTimeout)
	defer cancel()

	defer func() {
		if r := recover(); r != nil {
			handlerErr = fmt.Errorf("kafka handler panic: %v", r)

			slog.ErrorContext(
				handlerCtx,
				"panic in kafka handler",
				"error", r,
				"stack", string(debug.Stack()),
			)
		}
	}()

	return c.handler(handlerCtx, records)
}

func (c *AsyncCommitReader) resetOffset(record *kgo.Record) {
	c.client.SetOffsets(
		map[string]map[int32]kgo.EpochOffset{
			record.Topic: {
				record.Partition: {
					Epoch:  record.LeaderEpoch,
					Offset: record.Offset,
				},
			},
		},
	)
}

func (c *AsyncCommitReader) Stop() error {
	defer c.client.CloseAllowingRebalance()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	if err := c.client.CommitMarkedOffsets(ctx); err != nil {
		return fmt.Errorf("final kafka commit: %w", err)
	}

	return nil
}
