// Package consumer contains nsq consumer wrapper that simplifies
// message handling in applications.
package consumer

import (
	"context"
	"errors"

	"github.com/nsqio/go-nsq"
	"go.uber.org/zap"
)

var errHandlerNotDefined = errors.New("nsq handler not defined")

// Consumer is a wrapper around nsq.Consumer.
type Consumer struct {
	topic       string
	channel     string
	handler     nsq.Handler
	cfg         *nsq.Config
	logger      *zap.Logger
	nsqlookupd  []string
	nsqds       []string
	concurrency int
}

// New creates new consumer with default config (except for MaxInFlight param),
// and no concurrency. To modify defaults, use Options.
func New(topic, channel string, h nsq.Handler, opts ...Option) *Consumer {
	c := &Consumer{
		handler: h,

		topic:   topic,
		channel: channel,
	}
	for _, o := range opts {
		o(c)
	}
	if c.concurrency == 0 {
		c.concurrency = 1
	}
	if c.cfg == nil {
		c.cfg = nsq.NewConfig()
		c.cfg.MaxInFlight = 20 * c.concurrency
	}
	if len(c.nsqlookupd) == 0 && len(c.nsqds) == 0 {
		c.nsqds = []string{"127.0.0.1:4150"}
	}
	return c
}

// Run starts a consumer and blocks until context is canceled or consumer dies.
func (c *Consumer) Run(ctx context.Context) error {
	if c.handler == nil {
		return errHandlerNotDefined
	}

	cons, err := nsq.NewConsumer(c.topic, c.channel, c.cfg)
	if err != nil {
		return err
	}

	cons.SetLogger(&nsqLogger{logger: c.logger}, nsq.LogLevelDebug)
	cons.AddConcurrentHandlers(c.handler, c.concurrency)

	if len(c.nsqlookupd) > 0 {
		if err := cons.ConnectToNSQLookupds(c.nsqlookupd); err != nil {
			return err
		}
	} else {
		if err := cons.ConnectToNSQDs(c.nsqds); err != nil {
			return err
		}
	}

	// This is our main loop. It will continue to read off of our nsq
	// channel until either the consumer dies or context is canceled.
	for {
		select {
		case <-ctx.Done():
			// synchronously drain the queue before falling out of main
			cons.Stop()
			return nil
		case <-cons.StopChan:
			// consumer disconnected. Time to quit.
			return nil
		}
	}
}

type nsqLogger struct {
	logger *zap.Logger
}

// Output prints passed string.
func (l *nsqLogger) Output(_ int, s string) error {
	if l.logger != nil {
		switch s[:3] {
		case "INF":
			l.logger.Info(s[3:])
		case "WRN":
			l.logger.Warn(s[3:])
		case "ERR":
			l.logger.Error(s[3:])
		default:
			l.logger.Debug(s[3:])
		}
	}
	return nil
}
