package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Handler func(ctx context.Context, record *kgo.Record) error

type RetryConsumer struct {
	client         *kgo.Client
	handler        Handler
	retryInterval  time.Duration
	handlerTimeout time.Duration
}

func NewRetryConsumer(
	config Config,
	handler Handler,
) (*RetryConsumer, error) {
	if config.RetryInterval <= 0 {
		config.RetryInterval = 3 * time.Second
	}

	if config.HandlerTimeout <= 0 {
		config.HandlerTimeout = 10 * time.Second
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(config.Brokers...),
		kgo.ConsumeTopics(config.Topic),
		kgo.ConsumerGroup(config.GroupID),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),

		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),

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

	return &RetryConsumer{
		client:         client,
		handler:        handler,
		retryInterval:  config.RetryInterval,
		handlerTimeout: config.HandlerTimeout,
	}, nil
}

func (c *RetryConsumer) Run(ctx context.Context) error {
	slog.InfoContext(ctx, "starting manual commit consumer")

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

func (c *RetryConsumer) consume(ctx context.Context) (bool, error) {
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
		case ctx.Err() != nil:
			return false, nil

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

		if ctx.Err() != nil {
			return false, nil
		}

		c.resetOffset(record)

		return true, nil
	}

	if err := c.commit(ctx, record); err != nil {
		return false, fmt.Errorf("commit kafka record: %w", err)
	}

	return false, nil
}

func (c *RetryConsumer) handle(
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

func (c *RetryConsumer) commit(
	ctx context.Context,
	record *kgo.Record,
) error {
	commitCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx),
		5*time.Second,
	)
	defer cancel()

	return c.client.CommitRecords(commitCtx, record)
}

func (c *RetryConsumer) resetOffset(record *kgo.Record) {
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

func (c *RetryConsumer) Close() {
	c.client.CloseAllowingRebalance()
}
