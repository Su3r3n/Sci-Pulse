package gen

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/scipulse/scipulse/services/common-go/avro"
	"github.com/scipulse/scipulse/services/common-go/kafka"
)

const (
	// Topic is the synthetic load topic; its events must never reach silver/gold (§11.1).
	Topic = "load.synthetic"
	// Subject is the Schema Registry subject of Topic values (TopicNameStrategy).
	Subject = "load.synthetic-value"
)

// KafkaProducer adapts common-go/kafka.Producer (idempotent, acks=all, no key) to Producer.
type KafkaProducer struct {
	P *kafka.Producer
}

// Produce enqueues value asynchronously; franz-go blocks here when its buffer is full, which is
// the back-pressure that throttles the workers.
func (k KafkaProducer) Produce(value []byte, cb func(error)) {
	k.P.ProduceAsync(context.Background(), &kgo.Record{Topic: Topic, Value: value},
		func(_ *kgo.Record, err error) { cb(err) })
}

// Flush waits until buffered records are acknowledged or ctx expires.
func (k KafkaProducer) Flush(ctx context.Context) error { return k.P.Flush(ctx) }

type resolved struct {
	id     int
	schema avro.Schema
}

// SREncoder encodes events with the schema id taken from the Schema Registry. The schema is
// registered/looked up once, lazily, so the service starts even if the registry is still down;
// failed lookups are retried at most once per second.
type SREncoder struct {
	client *avro.Client
	codec  *avro.Codec

	ok atomic.Pointer[resolved]

	mu       sync.Mutex
	failedAt time.Time
	failErr  error
}

// NewSREncoder returns an encoder bound to client.
func NewSREncoder(client *avro.Client) *SREncoder {
	return &SREncoder{client: client, codec: avro.NewCodec(client)}
}

func (s *SREncoder) resolve() (*resolved, error) {
	if r := s.ok.Load(); r != nil {
		return r, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.ok.Load(); r != nil {
		return r, nil
	}
	if s.failErr != nil && time.Since(s.failedAt) < time.Second {
		return nil, s.failErr
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	id, err := s.client.RegisterSchema(ctx, Subject, SyntheticSchema)
	var sch avro.Schema
	if err == nil {
		sch, _, err = s.client.GetSchemaByID(ctx, id)
	}
	if err != nil {
		s.failedAt, s.failErr = time.Now(), fmt.Errorf("resolve schema %s: %w", Subject, err)
		return nil, s.failErr
	}
	r := &resolved{id: id, schema: sch}
	s.failErr = nil
	s.ok.Store(r)
	return r, nil
}

// Encode implements Encoder.
func (s *SREncoder) Encode(ev Event) ([]byte, error) {
	r, err := s.resolve()
	if err != nil {
		return nil, err
	}
	return s.codec.EncodeWithSchema(r.id, r.schema, ev)
}
