package pipeline

import (
	"strings"
	"time"
)

// DLQ reason codes from §3.3.
const (
	ReasonParseError         = "parse_error"
	ReasonMissingSourceID    = "missing_source_id"
	ReasonMissingTitle       = "missing_title"
	ReasonMissingPublishedAt = "missing_published_at"
	ReasonBadDOI             = "bad_doi"
	ReasonFuturePublishedAt  = "future_published_at"
	ReasonNoAuthors          = "no_authors"
	ReasonSchemaError        = "schema_error"
	ReasonHTTP404            = "http_404"
)

// DLQ stages matching contracts/dlq_envelope.v1.avsc.
const (
	StageFetch     = "fetch"
	StageParse     = "parse"
	StageMap       = "map"
	StageValidate  = "validate"
	StageSerialize = "serialize"
	StageProduce   = "produce"
)

// DLQTopicPapers is the Kafka topic for paper dead-letter events.
const DLQTopicPapers = "dlq.papers"

// DLQTopicCode is the Kafka topic for code-source (github, zenodo, gharchive) dead-letter events.
const DLQTopicCode = "dlq.code"

// Full Avro record names of the code contracts (used for TopicRecordNameStrategy subjects).
const (
	RecordRepoSnapshot = "org.scipulse.v1.RepoSnapshot"
	RecordRelease      = "org.scipulse.v1.Release"
	RecordSoftware     = "org.scipulse.v1.SoftwareRecord"
	RecordCodeEvent    = "org.scipulse.v1.CodeEvent"
)

// RawTopicFor returns the raw topic of a source: raw.code.* for code sources, raw.papers.<source> otherwise.
func RawTopicFor(source string) string {
	switch source {
	case "github":
		return "raw.code.github"
	case "zenodo":
		return "raw.code.zenodo"
	case "gharchive":
		return "raw.code.events"
	}
	return RawTopicForSource(source)
}

// DLQTopicFor returns dlq.code for raw.code.* topics and dlq.papers otherwise.
func DLQTopicFor(rawTopic string) string {
	if strings.HasPrefix(rawTopic, "raw.code.") {
		return DLQTopicCode
	}
	return DLQTopicPapers
}

// RawTopicForSource returns raw.papers.<source>.
func RawTopicForSource(source string) string {
	return "raw.papers." + source
}

// Paper matches contracts/paper.v1.avsc (org.scipulse.v1.Paper).
type Paper struct {
	Source       string    `avro:"source"`
	SourceID     string    `avro:"source_id"`
	DOI          *string   `avro:"doi"`
	ArxivID      *string   `avro:"arxiv_id"`
	Title        string    `avro:"title"`
	Abstract     *string   `avro:"abstract"`
	Comments     *string   `avro:"comments"`
	JournalRef   *string   `avro:"journal_ref"`
	Authors      []Author  `avro:"authors"`
	Topics       []string  `avro:"topics"`
	PublishedAt  time.Time `avro:"published_at"`
	UpdatedAt    time.Time `avro:"updated_at"`
	CitedByCount *int      `avro:"cited_by_count"`
	Links        []Link    `avro:"links"`
	IngestedAt   time.Time `avro:"ingested_at"`
}

// Author matches org.scipulse.v1.Author.
type Author struct {
	Name         string   `avro:"name"`
	ORCID        *string  `avro:"orcid"`
	Affiliations []string `avro:"affiliations"`
}

// Link matches org.scipulse.v1.Link.
type Link struct {
	URL  string `avro:"url"`
	Kind string `avro:"kind"`
}

// RepoSnapshot matches contracts/repo_snapshot.v1.avsc (org.scipulse.v1.RepoSnapshot).
type RepoSnapshot struct {
	RepoFullName string    `avro:"repo_full_name"`
	Stars        int       `avro:"stars"`
	Forks        int       `avro:"forks"`
	OpenIssues   int       `avro:"open_issues"`
	Archived     bool      `avro:"archived"`
	PushedAt     time.Time `avro:"pushed_at"`
	SnapshotAt   time.Time `avro:"snapshot_at"`
}

// Release matches contracts/release.v1.avsc (org.scipulse.v1.Release).
type Release struct {
	RepoFullName string    `avro:"repo_full_name"`
	Tag          string    `avro:"tag"`
	Name         *string   `avro:"name"`
	PublishedAt  time.Time `avro:"published_at"`
	Prerelease   bool      `avro:"prerelease"`
	FetchedAt    time.Time `avro:"fetched_at"`
}

// RelatedIdentifier matches org.scipulse.v1.RelatedIdentifier.
type RelatedIdentifier struct {
	Relation   string `avro:"relation"`
	Scheme     string `avro:"scheme"`
	Identifier string `avro:"identifier"`
}

// SoftwareRecord matches contracts/software_record.v1.avsc (org.scipulse.v1.SoftwareRecord).
type SoftwareRecord struct {
	RecordDOI          string              `avro:"record_doi"`
	ConceptDOI         *string             `avro:"concept_doi"`
	Version            *string             `avro:"version"`
	Title              string              `avro:"title"`
	PublishedAt        time.Time           `avro:"published_at"`
	RelatedIdentifiers []RelatedIdentifier `avro:"related_identifiers"`
	RepoFullName       *string             `avro:"repo_full_name"`
}

// DLQEnvelope matches contracts/dlq_envelope.v1.avsc (org.scipulse.v1.DlqEnvelope).
type DLQEnvelope struct {
	Reason        string    `avro:"reason"`
	Stage         string    `avro:"stage"`
	Source        string    `avro:"source"`
	OriginalTopic string    `avro:"original_topic"`
	OriginalKey   *string   `avro:"original_key"`
	Payload       []byte    `avro:"payload"`
	Error         string    `avro:"error"`
	FailedAt      time.Time `avro:"failed_at"`
	Attempt       int       `avro:"attempt"`
	RuleApplied   *string   `avro:"rule_applied"`
}

// RecordKey returns the Kafka UTF-8 message key for Paper:
// normalized DOI if present, otherwise "<source>:<source_id>".
func (p Paper) RecordKey() string {
	if p.DOI != nil && *p.DOI != "" {
		return *p.DOI
	}
	return p.Source + ":" + p.SourceID
}

// CodeEvent matches contracts/code_event.v1.avsc (org.scipulse.v1.CodeEvent). Type is the enum symbol.
type CodeEvent struct {
	EventID      string    `avro:"event_id"`
	Type         string    `avro:"type"`
	RepoFullName string    `avro:"repo_full_name"`
	ActorLogin   *string   `avro:"actor_login"`
	CreatedAt    time.Time `avro:"created_at"`
	ReplayedAt   time.Time `avro:"replayed_at"`
	SourceHour   string    `avro:"source_hour"`
}
