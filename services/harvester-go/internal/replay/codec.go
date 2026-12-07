package replay

import (
	"context"
	"fmt"

	"github.com/scipulse/scipulse/services/common-go/avro"
	"github.com/scipulse/scipulse/services/harvester-go/internal/pipeline"
	"github.com/scipulse/scipulse/services/harvester-go/internal/sink"
)

// AvroCodec implements Codec with Confluent Avro framing. Schemas are registered on first use, so
// building the codec does not contact the Schema Registry.
type AvroCodec struct {
	sr    *avro.Client
	codec *avro.Codec
}

// NewAvroCodec returns a Codec that talks to the Schema Registry at srURL.
func NewAvroCodec(srURL string) *AvroCodec {
	sr := avro.NewClient(srURL)
	return &AvroCodec{sr: sr, codec: avro.NewCodec(sr)}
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

// EncodePaper encodes a paper for topic with the schema registered under its value subject.
func (c *AvroCodec) EncodePaper(ctx context.Context, topic string, p pipeline.Paper) ([]byte, error) {
	subject := topic + "-value"
	id, err := c.sr.RegisterSchema(ctx, subject, sink.PaperSchemaV1)
	if err != nil {
		return nil, fmt.Errorf("register paper schema for %s: %w", subject, err)
	}
	schema, _, err := c.sr.GetSchemaByID(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("load paper schema %d: %w", id, err)
	}
	return c.codec.EncodeWithSchema(id, schema, &p)
}
