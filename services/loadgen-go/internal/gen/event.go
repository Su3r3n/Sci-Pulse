package gen

import (
	_ "embed"
	"math/rand/v2"
	"time"
)

// SyntheticSchema is the Avro schema of load.synthetic (contracts/synthetic_event.v1.avsc;
// a test keeps this copy identical to the contract file).
//
//go:embed synthetic_event.v1.avsc
var SyntheticSchema string

// Event is one synthetic_event.v1 record.
type Event struct {
	EventType  string    `avro:"event_type"`
	Country    string    `avro:"country"`
	LatencyMs  int32     `avro:"latency_ms"`
	Bytes      int32     `avro:"bytes"`
	ProducedAt time.Time `avro:"produced_at"`
	Synthetic  bool      `avro:"synthetic"`
}

var eventTypes = []string{"page_view", "click", "search", "download", "api_call"}

var countries = []string{"US", "DE", "GB", "FR", "CN", "JP", "IN", "BR", "CA", "RU", "NL", "SE", "KZ", "AU"}

// NewEvent builds a random plausible event stamped with now (UTC).
func NewEvent(r *rand.Rand, now time.Time) Event {
	// Latency: log-normal-ish, 5..~2000 ms; size: 200 B .. 500 KB.
	lat := int32(5 + r.ExpFloat64()*60)
	if lat > 5000 {
		lat = 5000
	}
	return Event{
		EventType:  eventTypes[r.IntN(len(eventTypes))],
		Country:    countries[r.IntN(len(countries))],
		LatencyMs:  lat,
		Bytes:      int32(200 + r.IntN(500_000)),
		ProducedAt: now.UTC(),
		Synthetic:  true,
	}
}
