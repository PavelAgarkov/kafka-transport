package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type BatchHandler func(
	ctx context.Context,
	records []*kgo.Record,
) error

type batchPartition struct {
	topic     string
	partition int32
}

type AsyncBatchCommitConsumer struct {
	client         *kgo.Client
	handler        BatchHandler
	batchSize      int
	batchTimeout   time.Duration
	retryInterval  time.Duration
	handlerTimeout time.Duration

	retryMu sync.Mutex
	retryAt map[batchPartition]time.Time
}

func NewAsyncBatchCommitConsumer(
	config Config,
	handler BatchHandler,
	hooks ...kgo.Hook,
) (*AsyncBatchCommitConsumer, error) {
	if config.BatchSize <= 0 {
		config.BatchSize = 100
	}

	if config.BatchTimeout <= 0 {
		config.BatchTimeout = 15 * time.Second
	}

	if config.RetryInterval <= 0 {
		config.RetryInterval = 3 * time.Second
	}

	if config.HandlerTimeout <= 0 {
		config.HandlerTimeout = 10 * time.Second
	}

	if config.CommitInterval <= 0 {
		config.CommitInterval = time.Second
	}

	c := &AsyncBatchCommitConsumer{
		handler:        handler,
		batchSize:      config.BatchSize,
		batchTimeout:   config.BatchTimeout,
		retryInterval:  config.RetryInterval,
		handlerTimeout: config.HandlerTimeout,
		retryAt:        make(map[batchPartition]time.Time),
	}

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
			kgo.BasicLogger(os.Stderr, kgo.LogLevelInfo, nil),
		),

		kgo.OnPartitionsAssigned(c.onPartitionsAssigned),
		kgo.OnPartitionsRevoked(c.onPartitionsRevoked),
		kgo.OnPartitionsLost(c.onPartitionsLost),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka batch consumer: %w", err)
	}

	c.client = client

	return c, nil
}

func (c *AsyncBatchCommitConsumer) Start(ctx context.Context) error {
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

func (c *AsyncBatchCommitConsumer) onPartitionsAssigned(
	ctx context.Context,
	_ *kgo.Client,
	partitions map[string][]int32,
) {
	slog.InfoContext(
		ctx,
		"kafka partitions assigned",
		"partitions", partitions,
	)
}

func (c *AsyncBatchCommitConsumer) onPartitionsRevoked(
	ctx context.Context,
	client *kgo.Client,
	partitions map[string][]int32,
) {
	slog.InfoContext(
		ctx,
		"kafka partitions revoked",
		"partitions", partitions,
	)

	commitCtx, cancel := context.WithTimeout(
		ctx,
		5*time.Second,
	)
	defer cancel()

	if err := client.CommitMarkedOffsets(commitCtx); err != nil {
		slog.ErrorContext(
			ctx,
			"kafka revoke commit failed",
			"error", err,
		)
	}

	c.clearRetryPartitions(client, partitions)
}

func (c *AsyncBatchCommitConsumer) onPartitionsLost(
	ctx context.Context,
	client *kgo.Client,
	partitions map[string][]int32,
) {
	slog.WarnContext(
		ctx,
		"kafka partitions lost",
		"partitions", partitions,
	)

	if len(partitions) == 0 {
		c.clearAllRetryPartitions(client)
		return
	}

	c.clearRetryPartitions(client, partitions)
}

func (c *AsyncBatchCommitConsumer) clearRetryPartitions(
	client *kgo.Client,
	partitions map[string][]int32,
) {
	c.retryMu.Lock()

	for topic, partitionIDs := range partitions {
		for _, partitionID := range partitionIDs {
			delete(
				c.retryAt,
				batchPartition{
					topic:     topic,
					partition: partitionID,
				},
			)
		}
	}

	c.retryMu.Unlock()

	client.ResumeFetchPartitions(partitions)
}

func (c *AsyncBatchCommitConsumer) clearAllRetryPartitions(
	client *kgo.Client,
) {
	partitions := make(map[string][]int32)

	c.retryMu.Lock()

	for partition := range c.retryAt {
		partitions[partition.topic] = append(
			partitions[partition.topic],
			partition.partition,
		)
	}

	clear(c.retryAt)

	c.retryMu.Unlock()

	if len(partitions) > 0 {
		client.ResumeFetchPartitions(partitions)
	}
}

func (c *AsyncBatchCommitConsumer) preparePollContext(
	ctx context.Context,
) (context.Context, context.CancelFunc) {
	now := time.Now()

	var nextRetry time.Time

	partitions := make(map[string][]int32)

	c.retryMu.Lock()

	for partition, retryAt := range c.retryAt {
		if !retryAt.After(now) {
			partitions[partition.topic] = append(
				partitions[partition.topic],
				partition.partition,
			)

			delete(c.retryAt, partition)

			continue
		}

		if nextRetry.IsZero() || retryAt.Before(nextRetry) {
			nextRetry = retryAt
		}
	}

	c.retryMu.Unlock()

	if len(partitions) > 0 {
		c.client.ResumeFetchPartitions(partitions)
	}

	if nextRetry.IsZero() {
		return context.WithCancel(ctx)
	}

	return context.WithDeadline(ctx, nextRetry)
}

func (c *AsyncBatchCommitConsumer) resetBatchOffset(records []*kgo.Record) {
	if len(records) == 0 {
		return
	}

	firstRecord := records[0]

	c.client.SetOffsets(
		map[string]map[int32]kgo.EpochOffset{
			firstRecord.Topic: {
				firstRecord.Partition: {
					Epoch:  firstRecord.LeaderEpoch,
					Offset: firstRecord.Offset,
				},
			},
		},
	)
}

func (c *AsyncBatchCommitConsumer) scheduleRetry(
	partition batchPartition,
	records []*kgo.Record,
) {
	c.client.PauseFetchPartitions(
		map[string][]int32{
			partition.topic: {partition.partition},
		},
	)

	c.resetBatchOffset(records)

	c.retryMu.Lock()

	c.retryAt[partition] = time.Now().Add(c.retryInterval)

	c.retryMu.Unlock()
}

func (c *AsyncBatchCommitConsumer) handle(ctx context.Context, records []*kgo.Record) error {
	handlerCtx, cancel := context.WithTimeout(ctx, c.handlerTimeout)
	defer cancel()

	return c.handler(handlerCtx, records)
}

func (c *AsyncBatchCommitConsumer) collectBatches(fetches kgo.Fetches) map[batchPartition][]*kgo.Record {
	batches := make(map[batchPartition][]*kgo.Record)

	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}

		partition := batchPartition{
			topic:     p.Topic,
			partition: p.Partition,
		}

		batches[partition] = append(
			batches[partition],
			p.Records...,
		)
	})

	for _, records := range batches {
		sort.SliceStable(records, func(i, j int) bool {
			return records[i].Offset < records[j].Offset
		})
	}

	return batches
}

func (c *AsyncBatchCommitConsumer) isPartitionPaused(
	partition batchPartition,
) bool {
	c.retryMu.Lock()
	defer c.retryMu.Unlock()

	_, exists := c.retryAt[partition]

	return exists
}

func (c *AsyncBatchCommitConsumer) consume(ctx context.Context) (bool, error) {
	pollCtx, cancel := c.preparePollContext(ctx)
	fetches := c.client.PollRecords(pollCtx, c.batchSize)

	pollErr := pollCtx.Err()
	cancel()

	defer c.client.AllowRebalance()

	if ctx.Err() != nil {
		return false, nil
	}

	retryFetch := false
	for _, fetchErr := range fetches.Errors() {
		err := fetchErr.Err

		var dataLoss *kgo.ErrDataLoss

		switch {
		case errors.Is(err, context.DeadlineExceeded) &&
			errors.Is(pollErr, context.DeadlineExceeded):

			// Истекло время ожидания retry одной из партиций.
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
			return false, fmt.Errorf(
				"fetch kafka batch: %w",
				err,
			)
		}
	}

	batches := c.collectBatches(fetches)
	if len(batches) == 0 {
		return retryFetch, nil
	}

	batchCtx, cancelBatch := context.WithTimeout(context.WithoutCancel(ctx), c.batchTimeout)
	defer cancelBatch()

	for partition, records := range batches {
		if ctx.Err() != nil {
			return false, nil
		}

		if c.isPartitionPaused(partition) {
			c.resetBatchOffset(records)
			continue
		}

		if batchCtx.Err() != nil {
			c.resetBatchOffset(records)
			continue
		}

		if err := c.handle(batchCtx, records); err != nil {
			slog.ErrorContext(
				ctx,
				"kafka batch processing failed",
				"topic", partition.topic,
				"partition", partition.partition,
				"firstOffset", records[0].Offset,
				"lastOffset", records[len(records)-1].Offset,
				"batchSize", len(records),
				"error", err,
			)

			c.scheduleRetry(partition, records)

			continue
		}

		lastRecord := records[len(records)-1]

		c.client.MarkCommitRecords(lastRecord)
	}

	return false, nil
}

func (c *AsyncBatchCommitConsumer) Stop() error {
	defer c.client.CloseAllowingRebalance()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	if err := c.client.CommitMarkedOffsets(ctx); err != nil {
		return fmt.Errorf("final kafka batch commit: %w", err)
	}

	return nil
}
