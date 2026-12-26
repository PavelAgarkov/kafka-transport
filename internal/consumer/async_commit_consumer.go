package consumer

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type AsyncCommitConsumer struct {
	client         *kgo.Client
	handler        Handler
	retryInterval  time.Duration
	handlerTimeout time.Duration
}

func NewAsyncCommitConsumer(
	config Config,
	handler Handler,
) (*AsyncCommitConsumer, error) {
	if config.RetryInterval <= 0 {
		config.RetryInterval = 3 * time.Second
	}

	if config.HandlerTimeout <= 0 {
		config.HandlerTimeout = 10 * time.Second
	}

	if config.CommitInterval <= 0 {
		config.CommitInterval = time.Second
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(config.Brokers...),
		kgo.ConsumeTopics(config.Topic),
		kgo.ConsumerGroup(config.GroupID),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),

		kgo.AutoCommitMarks(),
		kgo.AutoCommitInterval(config.CommitInterval),

		kgo.BlockRebalanceOnPoll(),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),

		kgo.WithLogger(
			kgo.BasicLogger(os.Stderr, kgo.LogLevelDebug, nil),
		),

		kgo.OnPartitionsAssigned(func(
			ctx context.Context,
			_ *kgo.Client,
			partitions map[string][]int32,
		) {
			slog.InfoContext(
				ctx,
				"kafka partitions assigned",
				"partitions", partitions,
			)
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}

	return &AsyncCommitConsumer{
		client:         client,
		handler:        handler,
		retryInterval:  config.RetryInterval,
		handlerTimeout: config.HandlerTimeout,
	}, nil
}

func (c *AsyncCommitConsumer) Run(ctx context.Context) error {
	log.Println("Starting consumer")
	for {
		if ctx.Err() != nil {
			return nil
		}

		retry, err := c.consume(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}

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

func (c *AsyncCommitConsumer) consume(
	ctx context.Context,
) (bool, error) {
	fetches := c.client.PollRecords(ctx, 1)

	defer c.client.AllowRebalance()

	if ctx.Err() != nil {
		return false, nil
	}

	retryFetch := false
	for _, fetchErr := range fetches.Errors() {
		err := fetchErr.Err

		var dataLoss *kgo.ErrDataLoss

		switch {
		case errors.As(err, &dataLoss):
			slog.ErrorContext(
				ctx,
				"kafka data loss detected",
				"topic", fetchErr.Topic,
				"partition", fetchErr.Partition,
				"error", err,
			)

		case isRetryableError(err):
			slog.WarnContext(
				ctx,
				"temporary kafka fetch error",
				"topic", fetchErr.Topic,
				"partition", fetchErr.Partition,
				"error", err,
			)

			retryFetch = true

		default:
			return false, fmt.Errorf(
				"fetch kafka messages: %w",
				err,
			)
		}
	}

	if ctx.Err() != nil {
		return false, nil
	}

	iter := fetches.RecordIter()

	if iter.Done() {
		return retryFetch, nil
	}

	record := iter.Next()

	if err := c.handle(ctx, record); err != nil {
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

func (c *AsyncCommitConsumer) handle(
	ctx context.Context,
	record *kgo.Record,
) error {
	handlerCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx),
		c.handlerTimeout,
	)
	defer cancel()

	return c.handler(handlerCtx, record)
}

func (c *AsyncCommitConsumer) resetOffset(record *kgo.Record) {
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

func (c *AsyncCommitConsumer) Close() error {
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
