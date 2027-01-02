package consumer

import (
	"context"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
)

type (
	Handler           func(ctx context.Context, records []*kgo.Record) error
	SingleHandler     func(ctx context.Context, record *kgo.Record) error
	RegistererFactory func(config Config, mode string, workerID int) prometheus.Registerer

	Reader interface {
		Start(ctx context.Context) error
		Stop() error
	}
)

func AdaptSingleHandler(handler SingleHandler) Handler {
	return func(ctx context.Context, records []*kgo.Record) error {
		if len(records) != 1 {
			return fmt.Errorf("expected one record, got %d", len(records))
		}

		return handler(ctx, records[0])
	}
}

func readerPrefix(kind string, groupID string, workerID int) string {
	return fmt.Sprintf("[kafka consumer mode=%s group=%s worker=%d]", kind, groupID, workerID)
}
