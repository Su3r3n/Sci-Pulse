package pipeline

import (
	"errors"
	"time"

	"github.com/scipulse/scipulse/services/harvester-go/internal/source"
)

// codeMapped is the output of a code mapper.
type codeMapped struct {
	record any
	name   string
	key    string
}

// codeError is a mapping failure with its DLQ reason code.
type codeError struct {
	reason string
	err    error
}

func (e *codeError) Error() string { return e.err.Error() }

func newCodeError(reason string, err error) *codeError { return &codeError{reason: reason, err: err} }

// processCode runs the code-source path: github, zenodo and gharchive records go to raw.code.* and dlq.code.
func processCode(raw source.RawRecord, now time.Time) RouteResult {
	topic := RawTopicFor(raw.Source)
	dlqTopic := DLQTopicFor(topic)

	fail := func(reason, stage string, err error) RouteResult {
		var origKey *string
		if raw.ID != "" {
			k := raw.ID
			origKey = &k
		}
		return RouteResult{
			Topic:  dlqTopic,
			Key:    derefString(origKey),
			Source: raw.Source,
			DLQ: &DLQEnvelope{
				Reason:        reason,
				Stage:         stage,
				Source:        raw.Source,
				OriginalTopic: topic,
				OriginalKey:   origKey,
				Payload:       raw.Body,
				Error:         err.Error(),
				FailedAt:      now.UTC(),
			},
		}
	}

	if raw.ParseError != nil {
		if raw.FetchReason != "" {
			return fail(raw.FetchReason, StageFetch, raw.ParseError)
		}
		return fail(ReasonParseError, StageParse, raw.ParseError)
	}

	var (
		m   codeMapped
		err *codeError
	)
	switch {
	case raw.Source == "github" && raw.Kind == "repo":
		m, err = mapGitHubRepo(raw)
	case raw.Source == "github" && raw.Kind == "release":
		m, err = mapGitHubRelease(raw)
	case raw.Source == "gharchive":
		m, err = mapGHArchiveEvent(raw)
	case raw.Source == "zenodo":
		m, err = mapZenodoRecord(raw)
	default:
		err = newCodeError(ReasonParseError, errors.New("unknown record kind "+raw.Kind+" for source "+raw.Source))
	}
	if err != nil {
		return fail(err.reason, StageMap, err)
	}
	return RouteResult{Topic: topic, Key: m.key, Record: m.record, RecordName: m.name, Source: raw.Source}
}
