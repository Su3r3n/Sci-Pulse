package replay

import (
	"context"
	"fmt"
	"sync"

	"github.com/scipulse/scipulse/services/common-go/avro"
	"github.com/scipulse/scipulse/services/harvester-go/internal/pipeline"
	"github.com/scipulse/scipulse/services/harvester-go/internal/sink"
)

// AvroCodec implements Codec with Confluent Avro framing. Schemas are registered on first use, so
// building the codec does not contact the Schema Registry.
type AvroCodec struct {
	sr    *avro.Client
	codec *avro.Codec

	mu    sync.Mutex
	paper map[string]paperSchema // value subject -> registered paper schema
}

// paperSchema is the schema ID and parsed schema for one paper subject, cached so that each record does
// not re-register the schema.
type paperSchema struct {
	id     int
	schema avro.Schema
}

// NewAvroCodec returns a Codec that talks to the Schema Registry at srURL.
func NewAvroCodec(srURL string) *AvroCodec {
	sr := avro.NewClient(srURL)
	return &AvroCodec{sr: sr, codec: avro.NewCodec(sr), paper: make(map[string]paperSchema)}
}

// DecodeEnvelope decodes a dlq.papers value.
func (c *AvroCodec) DecodeEnvelope(ctx context.Context, value []byte) (pipeline.DLQEnvelope, error) {
	var env pipeline.DLQEnvelope
	if _, err := c.codec.Decode(ctx, value, &env); err != nil {
		return pipeline.DLQEnvelope{}, err
	}
	return env, nil
}

// EncodeEnvelope encodes an envelope for dlq.papers.
func (c *AvroCodec) EncodeEnvelope(ctx context.Context, env pipeline.DLQEnvelope) ([]byte, error) {
	return c.codec.Encode(ctx, pipeline.DLQTopicPapers+"-value", sink.DLQEnvelopeSchemaV1, &env)
}

// EncodePaper encodes a paper for topic with the schema registered under its value subject. The schema
// is registered and loaded once per subject; later calls reuse it.
func (c *AvroCodec) EncodePaper(ctx context.Context, topic string, p pipeline.Paper) ([]byte, error) {
	subject := topic + "-value"
	ps, err := c.paperSchemaFor(ctx, subject)
	if err != nil {
		return nil, err
	}
	return c.codec.EncodeWithSchema(ps.id, ps.schema, &p)
}

// paperSchemaFor returns the cached schema for subject, registering and loading it on first use.
func (c *AvroCodec) paperSchemaFor(ctx context.Context, subject string) (paperSchema, error) {
	c.mu.Lock()
	ps, ok := c.paper[subject]
	c.mu.Unlock()
	if ok {
		return ps, nil
	}

	id, err := c.sr.RegisterSchema(ctx, subject, sink.PaperSchemaV1)
	if err != nil {
		return paperSchema{}, fmt.Errorf("register paper schema for %s: %w", subject, err)
	}
	schema, _, err := c.sr.GetSchemaByID(ctx, id)
	if err != nil {
		return paperSchema{}, fmt.Errorf("load paper schema %d: %w", id, err)
	}
	ps = paperSchema{id: id, schema: schema}

	c.mu.Lock()
	c.paper[subject] = ps
	c.mu.Unlock()
	return ps, nil
}
