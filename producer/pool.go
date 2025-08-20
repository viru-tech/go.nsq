package producer

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nsqio/go-nsq"
	"go.uber.org/zap"
)

var (
	// ErrStopped is returned by publish methods after Stop() being called on Pool.
	ErrStopped = errors.New("stopped")
	// ErrNotStarted is returned by publish methods if no Start() being called on Pool.
	ErrNotStarted = errors.New("not started")

	errEmptyNSQDAddress = errors.New("at least one nsqd address should be specified")
	errNoConnect        = errors.New("failed to connect to any producer")
)

const (
	defaultBufSize     = 100
	defaultConcurrency = 1
)

//go:generate mockgen -source=pool.go -package=producer -destination=pool_mock.go

// Publisher knows how to publish data into nsq.
type Publisher interface {
	Publish(data []byte) error
	MultiPublish(data [][]byte) error
	DeferredPublish(delay time.Duration, data []byte) error
}

// MultiPublisher knows how to publish data into different nsq topics.
type MultiPublisher interface {
	Publish(topic string, data []byte) error
	MultiPublish(topic string, data [][]byte) error
	DeferredPublish(topic string, delay time.Duration, data []byte) error
}

// Error is generated when producer fails to deliver a message.
// It contains original message and actual error.
type Error struct {
	Msg *Message
	Err error
}

// Pool represents pool of producers.
type Pool struct {
	nsqConfig *nsq.Config
	logger    *zap.Logger

	input     chan *Message
	messages  chan *Message
	successes chan *Message
	errors    chan *Error
	done      chan struct{}

	producers []*nsq.Producer

	wg        sync.WaitGroup
	startOnce sync.Once
	stopOnce  sync.Once

	bufferSize      int
	concurrency     int
	returnSuccesses bool
	returnErrors    bool
}

// NewPool creates pool of nsq connections. If not a single connection
// could be established to the passed nsqds, error is returned.
func NewPool(nsqd []string, opts ...Option) (*Pool, error) {
	if len(nsqd) == 0 {
		return nil, errEmptyNSQDAddress
	}

	pool := &Pool{
		bufferSize:  defaultBufSize,
		concurrency: defaultConcurrency,
		nsqConfig:   nsq.NewConfig(),
		input:       make(chan *Message),
		logger:      zap.NewNop(),
		errors:      make(chan *Error),
		successes:   make(chan *Message),
	}

	for _, o := range opts {
		o(pool)
	}

	pool.messages = make(chan *Message, pool.bufferSize)
	pool.producers = make([]*nsq.Producer, 0, pool.concurrency*len(nsqd))

	for _, host := range nsqd {
		for range pool.concurrency {
			if err := pool.connect(host); err != nil {
				pool.logger.Error("failed to connect",
					zap.String("addr", host),
					zap.Error(err))
			}
		}
	}

	if len(pool.producers) == 0 {
		return nil, errNoConnect
	}

	return pool, nil
}

// Publish publishes a message.
func (p *Pool) Publish(topic string, data []byte) error {
	return p.publish(topic, nil, 0, data)
}

// PublishWithKey publishes a message with key that identifies it.
// Note, key will not be sent to the queue, it can be used when
// handling errors and successes.
func (p *Pool) PublishWithKey(topic string, key interface{}, data []byte) error {
	return p.publish(topic, key, 0, data)
}

// MultiPublish publishes a slice of messages.
func (p *Pool) MultiPublish(topic string, data [][]byte) error {
	return p.publish(topic, nil, 0, data...)
}

// MultiPublishWithKey publishes a slice of messages with key
// that identifies it.
// Note, key will not be sent to the queue, it can be used when
// handling errors and successes.
func (p *Pool) MultiPublishWithKey(topic string, key interface{}, data [][]byte) error {
	return p.publish(topic, key, 0, data...)
}

// DeferredPublish publishes a message with specific delay.
func (p *Pool) DeferredPublish(topic string, delay time.Duration, data []byte) error {
	return p.publish(topic, nil, delay, data)
}

// DeferredPublishWithKey publishes a message with specific delay
// and key that identifies it.
// Note, key will not be sent to the queue, it can be used when
// handling errors and successes.
func (p *Pool) DeferredPublishWithKey(topic string, key interface{}, delay time.Duration, data []byte) error {
	return p.publish(topic, key, delay, data)
}

// Start connects to nsqd and starts pool of routines to publish messages.
func (p *Pool) Start() {
	p.startOnce.Do(func() {
		p.done = make(chan struct{})

		go func() {
			defer close(p.messages)

			for {
				select {
				case <-p.done:
					return
				case msg := <-p.input:
					p.messages <- msg
				}
			}
		}()

		p.wg.Add(len(p.producers))
		for i := 0; i < len(p.producers); i++ { //nolint:intrange
			go func(i int) {
				defer p.wg.Done()

				for msg := range p.messages {
					if err := publish(p.producers[i], msg); err != nil {
						if p.returnErrors {
							p.errors <- &Error{
								Msg: msg,
								Err: err,
							}
						} else {
							p.logger.Error("failed to publish message", zap.Error(err))
						}
					}

					if p.returnSuccesses {
						p.successes <- msg
					}
				}
			}(i)
		}
	})
}

// Stop initiates a graceful stop of the Producer pool (permanent)
//
// NOTE: this operation:
// 1) Stops publish methods from accepting new requests (ErrStopped is returned)
// 2) Waits until current buffer is fully consumed
// 3) Gracefully stops underlying nsq producers.
func (p *Pool) Stop() {
	p.stopOnce.Do(func() {
		if !p.started() {
			return
		}

		// prevent new messages from being queued
		close(p.done)

		p.wg.Wait()
		for _, p := range p.producers {
			p.Stop()
		}

		close(p.successes)
		close(p.errors)
	})
}

// Successes returns channel to get successfully delivered messages.
// It's necessary to use WithReturnSuccesses(true) when configuring pool.
// By default, messages will not be sent to the channel.
func (p *Pool) Successes() <-chan *Message {
	return p.successes
}

// Errors returns channel to get messages that failed to deliver.
// It's necessary to use WithReturnErrors(true) when configuring pool.
// By default, messages will not be sent to the channel.
func (p *Pool) Errors() <-chan *Error {
	return p.errors
}

func (p *Pool) started() bool {
	// done is initialized in Start().
	// If no start was called then done is nil
	return p.done != nil
}

func (p *Pool) publish(topic string, key interface{}, delay time.Duration, bodies ...[]byte) error {
	if !p.started() {
		return ErrNotStarted
	}

	msg := &Message{
		Topic:  topic,
		Key:    key,
		Delay:  delay,
		Bodies: bodies,
	}

	select {
	case <-p.done:
		return ErrStopped
	case p.input <- msg:
	}

	return nil
}

func (p *Pool) connect(host string) error {
	producer, err := nsq.NewProducer(host, p.nsqConfig)
	if err != nil {
		return fmt.Errorf("failed to create producer: %w", err)
	}
	if err := producer.Ping(); err != nil {
		return fmt.Errorf("failed to ping producer: %w", err)
	}
	p.producers = append(p.producers, producer)
	return nil
}

// SingleTopicPool wraps Pool to push messages into a fixed topic.
type SingleTopicPool struct {
	pool  *Pool
	topic string
}

// NewSingleTopicPool returns a new pool with fixed topic.
func NewSingleTopicPool(nsqd []string, topic string, opts ...Option) (*SingleTopicPool, error) {
	pool, err := NewPool(nsqd, opts...)
	if err != nil {
		return nil, err
	}

	return &SingleTopicPool{topic: topic, pool: pool}, nil
}

// Start connects to nsqd and starts pool of routines to publish messages.
func (p *SingleTopicPool) Start() {
	p.pool.Start()
}

// Stop initiates a graceful stop of the underlying producer pool.
func (p *SingleTopicPool) Stop() {
	p.pool.Stop()
}

// Publish publishes message into the configured topic.
func (p *SingleTopicPool) Publish(data []byte) error {
	return p.pool.publish(p.topic, nil, 0, data)
}

// PublishWithKey publishes message into the configured topic
// with key that identifies it.
// Note, key will not be sent to the queue, it can be used when
// handling errors and successes.
func (p *SingleTopicPool) PublishWithKey(key interface{}, data []byte) error {
	return p.pool.publish(p.topic, key, 0, data)
}

// MultiPublish publishes a slice of messages into the configured topic.
func (p *SingleTopicPool) MultiPublish(data [][]byte) error {
	return p.pool.publish(p.topic, nil, 0, data...)
}

// MultiPublishWithKey publishes a slice of messages into
// the configured topic with key that identifies it.
// Note, key will not be sent to the queue, it can be used when
// handling errors and successes.
func (p *SingleTopicPool) MultiPublishWithKey(key interface{}, data [][]byte) error {
	return p.pool.publish(p.topic, key, 0, data...)
}

// DeferredPublish publishes a message with specific delay.
func (p *SingleTopicPool) DeferredPublish(delay time.Duration, data []byte) error {
	return p.pool.publish(p.topic, nil, delay, data)
}

// DeferredPublishWithKey publishes a message with specific delay
// and key that identifies it.
// Note, key will not be sent to the queue, it can be used when
// handling errors and successes.
func (p *SingleTopicPool) DeferredPublishWithKey(delay time.Duration, key interface{}, data []byte) error {
	return p.pool.publish(p.topic, key, delay, data)
}
