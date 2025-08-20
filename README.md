# go.nsq

This is a library includes wrappers for initialisation and start of NSQ consumer/producer

## Producer

In general component creates a pool of NSQ producers connected to multiple nsqd for fault tolerance.
Pool has a buffer to store data to be queued when expecting load peak.

See [examples/producer](./examples/producer).

## Consumer

Nothing tricky here. Just a wrapper over standard nsq consumer

See [examples/consumer](./examples/consumer).
