package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

func RunAsyncBatchConsumer(
	ctx context.Context,
	config Config,
	handler BatchHandler,
	restartInterval time.Duration,
) error {
	if restartInterval <= 0 {
		restartInterval = 5 * time.Second
	}

	for {
		if ctx.Err() != nil {
			return nil
		}

		c, err := NewAsyncBatchCommitConsumer(config, handler)
		if err != nil {
			return fmt.Errorf(
				"create async batch consumer: %w",
				err,
			)
		}

		runErr := c.Run(ctx)
		closeErr := c.Close()

		if ctx.Err() != nil {
			return closeErr
		}

		if runErr == nil {
			return closeErr
		}

		if !isRestartableError(runErr) {
			return errors.Join(runErr, closeErr)
		}

		slog.WarnContext(
			ctx,
			"restarting async batch consumer",
			"groupID", config.GroupID,
			"topic", config.Topic,
			"error", runErr,
			"closeError", closeErr,
			"restartInterval", restartInterval,
		)

		select {
		case <-ctx.Done():
			return closeErr

		case <-time.After(restartInterval):
		}
	}
}

func RunManualConsumer(
	ctx context.Context,
	config Config,
	handler Handler,
	restartInterval time.Duration,
) error {
	if restartInterval <= 0 {
		restartInterval = 5 * time.Second
	}

	for {
		if ctx.Err() != nil {
			return nil
		}

		c, err := NewRetryConsumer(config, handler)
		if err != nil {
			return fmt.Errorf("create manual commit consumer: %w", err)
		}

		runErr := c.Run(ctx)

		c.Close()

		if ctx.Err() != nil {
			return runErr
		}

		if runErr == nil {
			return nil
		}

		if !isRestartableError(runErr) &&
			!errors.Is(runErr, context.DeadlineExceeded) {
			return runErr
		}

		slog.WarnContext(
			ctx,
			"restarting manual commit consumer",
			"groupID", config.GroupID,
			"topic", config.Topic,
			"error", runErr,
			"restartInterval", restartInterval,
		)

		select {
		case <-ctx.Done():
			return nil

		case <-time.After(restartInterval):
		}
	}
}

func RunAsyncConsumer(
	ctx context.Context,
	config Config,
	handler Handler,
	restartInterval time.Duration,
) error {
	if restartInterval <= 0 {
		restartInterval = 5 * time.Second
	}

	for {
		if ctx.Err() != nil {
			return nil
		}

		c, err := NewAsyncCommitConsumer(config, handler)
		if err != nil {
			return fmt.Errorf("create consumer: %w", err)
		}

		runErr := c.Run(ctx)
		closeErr := c.Close()

		if ctx.Err() != nil {
			return closeErr
		}

		if runErr == nil {
			return closeErr
		}

		if !isRestartableError(runErr) {
			return errors.Join(runErr, closeErr)
		}

		slog.WarnContext(
			ctx,
			"restarting kafka consumer",
			"groupID", config.GroupID,
			"topic", config.Topic,
			"error", runErr,
			"closeError", closeErr,
			"restartInterval", restartInterval,
		)

		select {
		case <-ctx.Done():
			return closeErr

		case <-time.After(restartInterval):
		}
	}
}
