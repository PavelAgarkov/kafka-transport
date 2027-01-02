package consumer

import (
	"errors"
	"io"
	"net"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func isRetryableError(err error) bool {
	if kafkaErr, ok := errors.AsType[*kerr.Error](err); ok {
		return kafkaErr.Retriable
	}

	if _, ok := errors.AsType[net.Error](err); ok {
		return true
	}

	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func isRestartableError(err error) bool {
	return isRetryableError(err) ||
		errors.Is(err, kgo.ErrClientClosed) ||
		errors.Is(err, kerr.IllegalGeneration) ||
		errors.Is(err, kerr.UnknownMemberID) ||
		errors.Is(err, kerr.RebalanceInProgress)
}
