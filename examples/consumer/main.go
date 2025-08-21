package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/nsqio/go-nsq"
	"github.com/viru-tech/go.nsq/consumer"
)

type myHandler struct{}

// HandleMessage handles message.
func (h *myHandler) HandleMessage(message *nsq.Message) error {
	// Add some action with message.
	_ = message
	return nil
}

func main() {
	nsqlookupd := []string{"nsdlookupd1:4161", "nsdlookupd2:4161"}
	topicToListen := "topic"
	channelToListen := "channel"

	nsqHandler := &myHandler{} // nsq.Handler interface
	concurrency := 5

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT)
	defer cancel()
	// you can use your own business logic to interrupt the message processing flow with cancel function.

	err := consumer.New(
		topicToListen,
		channelToListen,
		nsqHandler,
		consumer.WithConcurrency(concurrency),

		consumer.WithNSQLookupds(nsqlookupd...),
		// For connection with nsqd you may use consumer.WithNSQAddreses
		// consumer.WithNSQAddreses("nsqd:4051"),
	).Run(ctx)
	if err != nil {
		log.Printf("failed to run nsq consumer: %v", err)
	}
}
