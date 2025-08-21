package consumer

import (
	"github.com/nsqio/go-nsq"
	"go.uber.org/zap"
)

// Option is used to configure default consumer.
type Option func(*Consumer)

// WithConfig sets nsq config that should be used by the consumer.
func WithConfig(cfg *nsq.Config) Option {
	return func(c *Consumer) {
		c.cfg = cfg
	}
}

// WithConcurrency sets handling concurrency.
func WithConcurrency(n int) Option {
	return func(c *Consumer) {
		c.concurrency = n
	}
}

// WithNSQLookupds set lookupds address.
func WithNSQLookupds(address ...string) Option {
	return func(c *Consumer) {
		c.nsqlookupd = address
	}
}

// WithNSQAddreses set nsqds address.
func WithNSQAddreses(address ...string) Option {
	return func(c *Consumer) {
		c.nsqds = address
	}
}

// WithLogger sets logger.
func WithLogger(logger *zap.Logger) Option {
	return func(o *Consumer) {
		o.logger = logger
	}
}
