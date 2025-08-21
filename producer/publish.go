package producer

import (
	"time"

	"github.com/nsqio/go-nsq"
)

// Message defines data used to send a message to the queue.
type Message struct {
	Topic string
	// Key is a data that can identify a message or messages batch.
	// It may be necessary when handling errors and successes.
	Key    interface{}
	Bodies [][]byte
	Delay  time.Duration
}

func publish(p *nsq.Producer, msg *Message) error {
	if len(msg.Bodies) == 0 {
		return nil
	}

	if msg.Delay == 0 {
		if err := p.MultiPublish(msg.Topic, msg.Bodies); err != nil {
			return err
		}
		return nil
	}

	for _, body := range msg.Bodies {
		if len(body) == 0 {
			continue
		}
		if err := p.DeferredPublish(msg.Topic, msg.Delay, body); err != nil {
			return err
		}
	}
	return nil
}
