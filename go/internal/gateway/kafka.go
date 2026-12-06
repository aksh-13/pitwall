package gateway

import (
	"context"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaPublisher is the real Publisher: it writes messages to a Kafka topic.
type KafkaPublisher struct {
	client *kgo.Client
	topic  string
}

// NewKafkaPublisher prepares a producer. It does not connect yet; call Ping to
// find out whether Kafka is reachable.
func NewKafkaPublisher(brokers []string, topic string) (*KafkaPublisher, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		// Wait until every in-sync copy of the partition has the message
		// before calling it confirmed. The topics require two of the three
		// brokers to be in sync, so "confirmed" means at least two brokers
		// hold the message.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Idempotence is on by default in this client, and left on: if the
		// client retries a send after a network blip, Kafka recognises the
		// retry and does not store the message twice or out of order.
		//
		// Records with the same key (VIN) always go to the same partition,
		// which keeps each car's messages in order. This is the default
		// partitioner, stated here because the design depends on it.
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		// Collect messages for up to 5ms and send them as one batch.
		kgo.ProducerLinger(5*time.Millisecond),
		// Give up on a message after 30s so a dead Kafka surfaces as an
		// error instead of waiting forever.
		kgo.RecordDeliveryTimeout(30*time.Second),
	)
	if err != nil {
		return nil, err
	}
	return &KafkaPublisher{client: client, topic: topic}, nil
}

// Ping reports whether Kafka can be reached right now.
func (p *KafkaPublisher) Ping(ctx context.Context) error { return p.client.Ping(ctx) }

// Publish queues the message and returns immediately. done runs later, once
// Kafka has confirmed the message or given up on it.
func (p *KafkaPublisher) Publish(ctx context.Context, vin string, value []byte, done func(error)) {
	rec := &kgo.Record{Topic: p.topic, Key: []byte(vin), Value: value}
	p.client.Produce(ctx, rec, func(_ *kgo.Record, err error) { done(err) })
}

// Close sends anything still queued, then shuts the client down.
func (p *KafkaPublisher) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = p.client.Flush(ctx)
	p.client.Close()
}
