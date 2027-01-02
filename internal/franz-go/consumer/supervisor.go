package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kprom"
)

type consumerType string

const (
	Async  consumerType = "async"
	Manual consumerType = "manual"
)

func newReader(
	kind consumerType,
	config Config,
	handler Handler,
	factory RegistererFactory,
	workerID int,
	hooks ...kgo.Hook,
) (Reader, error) {
	if kind != Async && kind != Manual {
		return nil, fmt.Errorf("unknown consumer type: %s", kind)
	}

	allHooks := make([]kgo.Hook, 0, len(hooks)+1)
	if factory != nil {
		if registerer := factory(config, string(kind), workerID); registerer != nil {
			allHooks = append(allHooks, kprom.NewMetrics("kafka", kprom.Registerer(registerer)))
		}
	}
	allHooks = append(allHooks, hooks...)

	if kind == Manual {
		return NewManualCommitReader(config, workerID, handler, allHooks...)
	}

	return NewAsyncCommitReader(config, workerID, handler, allHooks...)
}

type Supervisor struct {
	registererFactory RegistererFactory
	wg                sync.WaitGroup
}

func NewSupervisor(factory RegistererFactory) *Supervisor {
	return &Supervisor{
		registererFactory: factory,
		wg:                sync.WaitGroup{},
	}
}

type Consumer struct {
	hooks           []kgo.Hook
	consumerType    consumerType
	ctx             context.Context
	cancel          context.CancelFunc
	config          Config
	handler         Handler
	restartInterval time.Duration
	runErr          error
}

func (cr *Consumer) setContext(ctx context.Context) {
	cr.ctx, cr.cancel = context.WithCancel(ctx)
	cr.runErr = nil
}

func NewConsumer(
	config Config,
	handler Handler,
	restartInterval time.Duration,
	consumerType consumerType,
	hooks ...kgo.Hook,
) (*Consumer, error) {
	if handler == nil {
		return nil, errors.New("handler is nil")
	}

	switch consumerType {
	case Async, Manual:
	default:
		return nil, fmt.Errorf("unknown consumer type: %s", consumerType)
	}

	if restartInterval <= 0 {
		restartInterval = 5 * time.Second
	}

	return &Consumer{
		config:          config,
		handler:         handler,
		restartInterval: restartInterval,
		consumerType:    consumerType,
		hooks:           append([]kgo.Hook(nil), hooks...),
	}, nil
}

func (cr *Consumer) runSession(factory RegistererFactory, workerID int) (runErr error) {
	reader, err := newReader(cr.consumerType, cr.config, cr.handler, factory, workerID, cr.hooks...)
	if err != nil {
		return fmt.Errorf("create kafka consumer: %w", err)
	}

	defer func() {
		if err := reader.Stop(); err != nil {
			slog.ErrorContext(
				cr.ctx,
				"stop kafka consumer failed",
				"consumerType", cr.consumerType,
				"groupID", cr.config.GroupID,
				"topic", cr.config.Topic,
				"error", err,
			)

			runErr = errors.Join(runErr, fmt.Errorf("close kafka consumer: %w", err))
		}
	}()

	return reader.Start(cr.ctx)
}

func (s *Supervisor) StartConsumers(ctx context.Context, consumers []*Consumer) error {
	for i, cr := range consumers {
		if cr == nil {
			return fmt.Errorf("consumer %d is nil", i)
		}
		cr.setContext(ctx)
	}

	for workerID, cr := range consumers {
		s.wg.Add(1)
		go func(cr *Consumer, workerID int) {
			defer s.wg.Done()
			defer cr.cancel()

			defer func() {
				if r := recover(); r != nil {
					cr.runErr = fmt.Errorf("consumer panic: %v", r)

					slog.ErrorContext(
						cr.ctx,
						"panic in consumer",
						"groupID", cr.config.GroupID,
						"topic", cr.config.Topic,
						"error", r,
						"stack", string(debug.Stack()),
					)
				}
			}()

			cr.run(s.registererFactory, workerID)
		}(cr, workerID)
	}

	return nil
}

func (cr *Consumer) run(factory RegistererFactory, workerID int) {
	for {
		if cr.ctx.Err() != nil {
			return
		}

		runErr := cr.runSession(factory, workerID)
		if runErr == nil {
			return
		}

		if cr.ctx.Err() != nil {
			cr.runErr = runErr
			return
		}

		if !isRestartableError(runErr) &&
			!errors.Is(runErr, context.DeadlineExceeded) {

			cr.runErr = runErr

			slog.ErrorContext(
				cr.ctx,
				"manual commit reader stopped",
				"groupID", cr.config.GroupID,
				"topic", cr.config.Topic,
				"error", runErr,
			)

			return
		}

		slog.WarnContext(
			cr.ctx,
			"restarting manual commit reader",
			"groupID", cr.config.GroupID,
			"topic", cr.config.Topic,
			"error", runErr,
			"restartInterval", cr.restartInterval,
		)

		select {
		case <-cr.ctx.Done():
			return

		case <-time.After(cr.restartInterval):
		}
	}
}

func (s *Supervisor) StopConsumers(consumers []*Consumer) error {
	for _, cr := range consumers {
		if cr != nil && cr.cancel != nil {
			cr.cancel()
		}
	}

	s.wg.Wait()

	var result error

	for _, cr := range consumers {
		if cr == nil {
			continue
		}

		result = errors.Join(result, cr.runErr)
	}

	return result
}
