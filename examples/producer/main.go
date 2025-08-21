package main

import (
	"log"
	"time"

	"github.com/viru-tech/go.nsq/producer"
)

func main() {
	// Initialisation
	nsqd := []string{"nsdq1:4050", "nsqd2:4050"}
	concurrency := 5 // 5 producers will be started for each nsqd
	topicName := "some_topic"
	bufferSize := 10000 // buffer is for 10000 messages

	pool, err := producer.NewPool(nsqd,
		producer.WithBufferSize(bufferSize),
		producer.WithConcurrency(concurrency),
	)
	if err != nil {
		log.Fatalf("failed to create pool: %v", err)
	}

	pool.Start()
	defer pool.Stop()

	// Publish message
	message := []byte("message")
	err = pool.Publish(topicName, message)
	if err != nil {
		log.Printf("failed to publish: %v", err)
		return
	}
	// Multi publish
	messages := [][]byte{
		[]byte("multi message one"),
		[]byte("multi message two"),
	}
	err = pool.MultiPublish(topicName, messages)
	if err != nil {
		log.Printf("failed to multi-publish: %v", err)
		return
	}

	// Deferred publish
	deferredMessage := []byte("deferred message")
	err = pool.DeferredPublish(topicName, 10*time.Second, deferredMessage)
	if err != nil {
		log.Printf("failed to defer publish: %v", err)
		return
	}
}
