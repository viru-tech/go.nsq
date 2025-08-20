package producer

import (
	"github.com/nsqio/go-nsq"
	"go.uber.org/zap"
)

// Option is used to configure default producer.
type Option func(*Pool)

// WithBufferSize sets producer pool buffer size.
func WithBufferSize(bufferSize int) Option {
	return func(o *Pool) {
		o.bufferSize = bufferSize
	}
}

// WithConcurrency specifies how many connections are
// created to a single nsqd host.
func WithConcurrency(concurrency int) Option {
	return func(o *Pool) {
		o.concurrency = concurrency
	}
}

// WithLogger sets logger.
func WithLogger(logger *zap.Logger) Option {
	return func(o *Pool) {
		o.logger = logger
	}
}

// WithNsqConfig sets nsq config.
func WithNsqConfig(cfg *nsq.Config) Option {
	return func(o *Pool) {
		o.nsqConfig = cfg
	}
}

// WithReturnSuccesses determines whether successfully delivered messages
// will be returned from Error channel. If passed value is true, you MUST
// read from the Successes channel (default false).
func WithReturnSuccesses(watch bool) Option {
	return func(o *Pool) {
		if watch {
			o.returnSuccesses = true
		}
	}
}

// WithReturnErrors determines whether errors will be returned
// from Error channel. If passed value is true, you MUST read
// from the Error channel (default false).
func WithReturnErrors(watch bool) Option {
	return func(o *Pool) {
		if watch {
			o.returnErrors = true
		}
	}
}
