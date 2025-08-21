//go:build integration

package producer

import (
	"context"
	"fmt"
	"log"
	"os"
	"testing"
	"time"

	"github.com/nsqio/go-nsq"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

var nsqdEndpoint string

func TestMain(m *testing.M) {
	shutdown, err := setup()
	if err != nil {
		log.Fatalf("failed to setup nsq: %v", err)
	}

	code := m.Run()
	shutdown()
	os.Exit(code)
}

func setup() (func(), error) {
	nsqdContainer, err := testcontainers.GenericContainer(context.Background(),
		testcontainers.GenericContainerRequest{
			ContainerRequest: testcontainers.ContainerRequest{
				Image:        "nsqio/nsq:v1.2.1",
				Cmd:          []string{"/nsqd", "-mem-queue-size=100"},
				ExposedPorts: []string{"4150/tcp", "4151/tcp"},
				WaitingFor:   wait.NewHTTPStrategy("/ping").WithPort("4151/tcp"),
			},
			Started: true,
		})
	if err != nil {
		return nil, fmt.Errorf("failed to start nsq: %w", err)
	}

	nsqdEndpoint, err = nsqdContainer.PortEndpoint(context.Background(), "4150", "")
	if err != nil {
		return nil, fmt.Errorf("failed to get nsq endpoint: %w", err)
	}

	return func() {
		if nsqdContainer != nil {
			_ = nsqdContainer.Terminate(context.Background())
		}
	}, nil
}

func TestStartWithUnavailableNode(t *testing.T) {
	t.Parallel()

	pool, err := NewPool([]string{nsqdEndpoint, "192.168.10.254:4500"})
	require.NoError(t, err)
	require.Len(t, pool.producers, 1)

	pool.Start()
	t.Cleanup(func() {
		pool.Stop()
	})

	message := []byte("message")
	err = pool.Publish("test", message)
	require.NoError(t, err)
}

func TestPublish(t *testing.T) {
	t.Parallel()

	var (
		topic   = t.Name()
		payload = []byte("data")
	)

	pool, err := NewPool([]string{nsqdEndpoint})
	require.NoError(t, err)
	pool.Start()

	consumer, err := nsq.NewConsumer(topic, "test_channel", nsq.NewConfig())
	require.NoError(t, err)

	receivedCh := make(chan struct{})
	consumer.AddHandler(nsq.HandlerFunc(func(m *nsq.Message) error {
		require.Equal(t, payload, m.Body)
		close(receivedCh)
		return nil
	}))
	t.Cleanup(func() {
		consumer.Stop()
		pool.Stop()
	})

	err = consumer.ConnectToNSQD(nsqdEndpoint)
	require.NoError(t, err)

	err = pool.Publish(topic, payload)
	require.NoError(t, err)

	timer := time.NewTimer(100 * time.Millisecond)
	t.Cleanup(func() {
		timer.Stop()
	})

	select {
	case <-receivedCh:
	case <-timer.C:
		t.Error("did not receive message within 100ms")
	}
}

func TestPublishWithKey(t *testing.T) {
	t.Parallel()

	var (
		topic   = t.Name()
		key     = "some-key"
		payload = []byte("data")
	)

	pool, err := NewPool([]string{nsqdEndpoint}, WithReturnSuccesses(true))
	require.NoError(t, err)
	pool.Start()

	consumer, err := nsq.NewConsumer(topic, "test_publish_with_key_channel", nsq.NewConfig())
	require.NoError(t, err)

	receivedCh := make(chan struct{})
	consumer.AddHandler(nsq.HandlerFunc(func(m *nsq.Message) error {
		require.Equal(t, payload, m.Body)
		close(receivedCh)
		return nil
	}))
	t.Cleanup(func() {
		consumer.Stop()
		pool.Stop()
	})

	err = consumer.ConnectToNSQD(nsqdEndpoint)
	require.NoError(t, err)

	err = pool.PublishWithKey(topic, key, payload)
	require.NoError(t, err)

	timer := time.NewTimer(100 * time.Millisecond)
	t.Cleanup(func() {
		timer.Stop()
	})

	for range 2 {
		select {
		case msg := <-pool.Successes():
			require.Equal(t, key, msg.Key)
			require.Equal(t, topic, msg.Topic)
			require.Equal(t, [][]byte{payload}, msg.Bodies)
		case <-receivedCh:
		case <-timer.C:
			t.Error("did not receive message within 100ms")
		}
	}
}

func TestMultiPublish(t *testing.T) {
	t.Parallel()

	var (
		topic   = t.Name()
		payload = [][]byte{[]byte("data1"), []byte("data2")}
	)

	pool, err := NewPool([]string{nsqdEndpoint})
	require.NoError(t, err)
	pool.Start()

	consumer, err := nsq.NewConsumer(topic, "channel_multi_publish", nsq.NewConfig())
	require.NoError(t, err)

	receivedCh := make(chan struct{})
	var received int
	consumer.AddHandler(nsq.HandlerFunc(func(m *nsq.Message) error {
		require.Contains(t, payload, m.Body)
		received++
		if received == len(payload) {
			close(receivedCh)
		}
		return nil
	}))
	t.Cleanup(func() {
		consumer.Stop()
		pool.Stop()
	})

	err = consumer.ConnectToNSQD(nsqdEndpoint)
	require.NoError(t, err)

	err = pool.MultiPublish(topic, payload)
	require.NoError(t, err)

	timer := time.NewTimer(100 * time.Millisecond)
	t.Cleanup(func() {
		timer.Stop()
	})

	select {
	case <-receivedCh:
	case <-timer.C:
		t.Error("did not receive message within 100ms")
	}
}

func TestMultiPublishWithKey(t *testing.T) {
	t.Parallel()

	var (
		topic   = t.Name()
		key     = "some-key"
		payload = [][]byte{[]byte("data1"), []byte("data2")}
	)

	pool, err := NewPool([]string{nsqdEndpoint}, WithReturnSuccesses(true))
	require.NoError(t, err)
	pool.Start()

	consumer, err := nsq.NewConsumer(topic, "test_multi_publish_with_key_channel", nsq.NewConfig())
	require.NoError(t, err)

	receivedCh := make(chan struct{})
	var received int
	consumer.AddHandler(nsq.HandlerFunc(func(m *nsq.Message) error {
		require.Contains(t, payload, m.Body)
		received++
		if received == len(payload) {
			close(receivedCh)
		}
		return nil
	}))
	t.Cleanup(func() {
		consumer.Stop()
		pool.Stop()
	})

	err = consumer.ConnectToNSQD(nsqdEndpoint)
	require.NoError(t, err)

	err = pool.MultiPublishWithKey(topic, key, payload)
	require.NoError(t, err)

	timer := time.NewTimer(100 * time.Millisecond)
	t.Cleanup(func() {
		timer.Stop()
	})

	for range len(payload) * 2 {
		select {
		case msg := <-pool.Successes():
			require.Equal(t, key, msg.Key)
			require.Equal(t, topic, msg.Topic)
			require.Equal(t, payload, msg.Bodies)
		case <-receivedCh:
		case <-timer.C:
			t.Error("did not receive message within 100ms")
		}
	}
}

func TestPublishAfterStop(t *testing.T) {
	t.Parallel()

	pool, err := NewPool([]string{nsqdEndpoint})
	require.NoError(t, err)

	pool.Start()

	pool.Stop()

	err = pool.Publish("test", []byte("data"))
	require.Equal(t, ErrStopped, err)
}

func TestPublishBeforeStart(t *testing.T) {
	t.Parallel()

	pool, err := NewPool([]string{nsqdEndpoint})
	require.NoError(t, err)

	err = pool.Publish("test", []byte("data"))
	require.Equal(t, ErrNotStarted, err)
}

func TestStopWithoutStart(t *testing.T) {
	t.Parallel()

	pool, err := NewPool([]string{nsqdEndpoint})
	require.NoError(t, err)

	pool.Stop()
}

func TestDoubleStop(t *testing.T) {
	t.Parallel()

	pool, err := NewPool([]string{nsqdEndpoint})
	require.NoError(t, err)

	pool.Start()

	pool.Stop()
	pool.Stop()
}
