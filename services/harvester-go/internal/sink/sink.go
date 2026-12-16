package sink

import (
	"context"
	_ "embed"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/scipulse/scipulse/services/common-go/avro"
	"github.com/scipulse/scipulse/services/common-go/kafka"
	"github.com/scipulse/scipulse/services/harvester-go/internal/metrics"
	"github.com/scipulse/scipulse/services/harvester-go/internal/pipeline"
)

//go:embed schemas/paper.v1.avsc
var PaperSchemaV1 string

//go:embed schemas/dlq_envelope.v1.avsc
var DLQEnvelopeSchemaV1 string

//go:embed schemas/repo_snapshot.v1.avsc
var RepoSnapshotSchemaV1 string

//go:embed schemas/release.v1.avsc
var ReleaseSchemaV1 string

//go:embed schemas/software_record.v1.avsc
var SoftwareRecordSchemaV1 string

//go:embed schemas/code_event.v1.avsc
var CodeEventSchemaV1 string

// recordSchemas maps a full Avro record name to its schema text.
var recordSchemas = map[string]string{
	pipeline.RecordRepoSnapshot: RepoSnapshotSchemaV1,
	pipeline.RecordRelease:      ReleaseSchemaV1,
	pipeline.RecordSoftware:     SoftwareRecordSchemaV1,
	"org.scipulse.v1.CodeEvent": CodeEventSchemaV1,
}

// SubjectFor returns the Schema Registry subject: TopicRecordNameStrategy for raw.code.github
// (the topic carries two record types), TopicNameStrategy ("<topic>-value") for all other topics.
func SubjectFor(topic, recordName string) string {
	if topic == "raw.code.github" {
		return topic + "-" + recordName
	}
	return topic + "-value"
}

// BatchItem pairs a routed pipeline output with the original raw bytes for DLQ fallback.
type BatchItem struct {
	Result  pipeline.RouteResult
	RawBody []byte
}

// Sink produces validated papers and DLQ envelopes to Kafka.
type Sink interface {
	ProduceBatch(ctx context.Context, items []BatchItem) error
	Flush(ctx context.Context) error
	Close() error
}

// KafkaSink encodes records with Confluent Avro framing and produces them via common-go/kafka.
type KafkaSink struct {
	producer *kafka.Producer
	srClient *avro.Client
	codec    *avro.Codec
	metrics  *metrics.Metrics
	logger   *slog.Logger
}

// NewKafkaSink constructs a KafkaSink backed by a common-go kafka.Producer and avro.Codec.
func NewKafkaSink(producer *kafka.Producer, srClient *avro.Client, m *metrics.Metrics, logger *slog.Logger) (*KafkaSink, error) {
	if producer == nil {
		return nil, fmt.Errorf("sink: producer must not be nil")
	}
	if srClient == nil {
		return nil, fmt.Errorf("sink: schema registry client must not be nil")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &KafkaSink{
		producer: producer,
		srClient: srClient,
		codec:    avro.NewCodec(srClient),
		metrics:  m,
		logger:   logger,
	}, nil
}

// EnsureSchemas pre-registers the schemas of the given sources: paper.v1 and dlq_envelope.v1 for
// paper sources, the code record schemas and the dlq.code envelope for github and zenodo.
func (s *KafkaSink) EnsureSchemas(ctx context.Context, srClient *avro.Client, sources []string) error {
	if _, err := srClient.RegisterSchema(ctx, pipeline.DLQTopicPapers+"-value", DLQEnvelopeSchemaV1); err != nil {
		return fmt.Errorf("register dlq schema: %w", err)
	}
	codeDLQ := false
	reg := func(subj, schema string) error {
		if _, err := srClient.RegisterSchema(ctx, subj, schema); err != nil {
			return fmt.Errorf("register schema for %s: %w", subj, err)
		}
		return nil
	}
	for _, src := range sources {
		switch src {
		case "github":
			for _, name := range []string{pipeline.RecordRepoSnapshot, pipeline.RecordRelease} {
				if err := reg(SubjectFor(pipeline.RawTopicFor(src), name), recordSchemas[name]); err != nil {
					return err
				}
			}
			codeDLQ = true
		case "gharchive":
			if err := reg(SubjectFor(pipeline.RawTopicFor(src), pipeline.RecordCodeEvent), CodeEventSchemaV1); err != nil {
				return err
			}
			codeDLQ = true
		case "zenodo":
			if err := reg(SubjectFor(pipeline.RawTopicFor(src), pipeline.RecordSoftware), SoftwareRecordSchemaV1); err != nil {
				return err
			}
			codeDLQ = true
		default:
			if err := reg(pipeline.RawTopicForSource(src)+"-value", PaperSchemaV1); err != nil {
				return err
			}
		}
	}
	if codeDLQ {
		if err := reg(pipeline.DLQTopicCode+"-value", DLQEnvelopeSchemaV1); err != nil {
			return err
		}
	}
	return nil
}

// resolveSchema registers schemaStr under subject and returns its ID and parsed form.
// Its errors are about the registry or the network, not about the record, so callers must not DLQ them.
func (s *KafkaSink) resolveSchema(ctx context.Context, subject, schemaStr string) (int, avro.Schema, error) {
	id, err := s.srClient.RegisterSchema(ctx, subject, schemaStr)
	if err != nil {
		return 0, nil, err
	}
	schema, _, err := s.srClient.GetSchemaByID(ctx, id)
	if err != nil {
		return 0, nil, err
	}
	return id, schema, nil
}

// ProduceBatch Avro-encodes and synchronously produces all items in a batch.
// If a Paper cannot be serialized against its schema, it is rerouted to dlq.papers with reason="schema_error";
// a code record goes to dlq.code the same way.
// A Schema Registry or network failure fails the whole batch instead, so the cursor does not advance
// and the batch is retried; such failures say nothing about the record.
func (s *KafkaSink) ProduceBatch(ctx context.Context, items []BatchItem) error {
	if len(items) == 0 {
		return nil
	}

	records := make([]*kgo.Record, 0, len(items))
	topicsSeen := make(map[string]struct{})

	for _, item := range items {
		res := item.Result
		if res.Paper != nil {
			subject := res.Topic + "-value"
			schemaID, schema, err := s.resolveSchema(ctx, subject, PaperSchemaV1)
			if err != nil {
				return fmt.Errorf("resolve paper schema for %s: %w", subject, err)
			}
			wire, err := s.codec.EncodeWithSchema(schemaID, schema, res.Paper)
			if err != nil {
				s.logger.Warn("paper avro serialization failed, routing to dlq",
					"source", res.Paper.Source,
					"source_id", res.Paper.SourceID,
					"error", err)
				s.metrics.IncDLQ(res.Paper.Source, pipeline.ReasonSchemaError)

				var origKey *string
				if res.Key != "" {
					k := res.Key
					origKey = &k
				}
				dlq := &pipeline.DLQEnvelope{
					Reason:        pipeline.ReasonSchemaError,
					Stage:         pipeline.StageSerialize,
					Source:        res.Paper.Source,
					OriginalTopic: res.Topic,
					OriginalKey:   origKey,
					Payload:       item.RawBody,
					Error:         err.Error(),
					FailedAt:      time.Now().UTC(),
					Attempt:       0,
					RuleApplied:   nil,
				}
				dlqWire, dlqErr := s.codec.Encode(ctx, pipeline.DLQTopicPapers+"-value", DLQEnvelopeSchemaV1, dlq)
				if dlqErr != nil {
					return fmt.Errorf("encode schema_error dlq envelope: %w", dlqErr)
				}
				records = append(records, &kgo.Record{
					Topic: pipeline.DLQTopicPapers,
					Key:   []byte(res.Key),
					Value: dlqWire,
				})
				topicsSeen[pipeline.DLQTopicPapers] = struct{}{}
				continue
			}

			records = append(records, &kgo.Record{
				Topic: res.Topic,
				Key:   []byte(res.Key),
				Value: wire,
			})
			topicsSeen[res.Topic] = struct{}{}
			continue
		}

		if res.Record != nil {
			schemaStr, ok := recordSchemas[res.RecordName]
			if !ok {
				return fmt.Errorf("unknown record name %q for topic %s", res.RecordName, res.Topic)
			}
			subject := SubjectFor(res.Topic, res.RecordName)
			schemaID, schema, err := s.resolveSchema(ctx, subject, schemaStr)
			if err != nil {
				return fmt.Errorf("resolve schema for %s: %w", subject, err)
			}
			wire, err := s.codec.EncodeWithSchema(schemaID, schema, res.Record)
			if err != nil {
				s.logger.Warn("record avro serialization failed, routing to dlq",
					"source", res.Source, "record", res.RecordName, "key", res.Key, "error", err)
				s.metrics.IncDLQ(res.Source, pipeline.ReasonSchemaError)

				var origKey *string
				if res.Key != "" {
					k := res.Key
					origKey = &k
				}
				dlqTopic := pipeline.DLQTopicFor(res.Topic)
				dlq := &pipeline.DLQEnvelope{
					Reason:        pipeline.ReasonSchemaError,
					Stage:         pipeline.StageSerialize,
					Source:        res.Source,
					OriginalTopic: res.Topic,
					OriginalKey:   origKey,
					Payload:       item.RawBody,
					Error:         err.Error(),
					FailedAt:      time.Now().UTC(),
				}
				dlqWire, dlqErr := s.codec.Encode(ctx, dlqTopic+"-value", DLQEnvelopeSchemaV1, dlq)
				if dlqErr != nil {
					return fmt.Errorf("encode schema_error dlq envelope: %w", dlqErr)
				}
				records = append(records, &kgo.Record{Topic: dlqTopic, Key: []byte(res.Key), Value: dlqWire})
				topicsSeen[dlqTopic] = struct{}{}
				continue
			}
			records = append(records, &kgo.Record{Topic: res.Topic, Key: []byte(res.Key), Value: wire})
			topicsSeen[res.Topic] = struct{}{}
			continue
		}

		if res.DLQ != nil {
			dlqTopic := res.Topic
			if dlqTopic == "" {
				dlqTopic = pipeline.DLQTopicPapers
			}
			wire, err := s.codec.Encode(ctx, dlqTopic+"-value", DLQEnvelopeSchemaV1, res.DLQ)
			if err != nil {
				return fmt.Errorf("encode dlq envelope: %w", err)
			}
			var keyBytes []byte
			if res.Key != "" {
				keyBytes = []byte(res.Key)
			}
			records = append(records, &kgo.Record{
				Topic: dlqTopic,
				Key:   keyBytes,
				Value: wire,
			})
			topicsSeen[dlqTopic] = struct{}{}
		}
	}

	if len(records) == 0 {
		return nil
	}

	start := time.Now()
	if err := s.producer.ProduceRecordsSync(ctx, records...); err != nil {
		return fmt.Errorf("produce batch to kafka: %w", err)
	}
	dur := time.Since(start)
	for topic := range topicsSeen {
		s.metrics.ObserveProduceLatency(topic, dur)
	}
	return nil
}

// Flush flushes any buffered records on the underlying Kafka producer.
func (s *KafkaSink) Flush(ctx context.Context) error {
	return s.producer.Flush(ctx)
}

// Close flushes and shuts down the Kafka producer.
func (s *KafkaSink) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return s.producer.Shutdown(ctx)
}
