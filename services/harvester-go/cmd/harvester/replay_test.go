package main

// Tests for the replay-dlq subcommand (sprint/C2.md), written before the code.
// main() turns any error from run() into exit code 1 and nil into 0, so run's result is the exit code.

import (
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"
)

func TestRunReplayDLQIsAKnownSubcommand(t *testing.T) {
	err := run([]string{"replay-dlq"}) // --reason and --since are missing
	if err == nil {
		t.Fatal("replay-dlq without --reason/--since must exit 1")
	}
	if strings.Contains(err.Error(), "unknown subcommand") {
		t.Fatalf("replay-dlq must be a known subcommand, got %v", err)
	}
}

func TestRunReplayDLQRequiresReason(t *testing.T) {
	if err := run([]string{"replay-dlq", "--since", "2026-12-01T00:00:00Z"}); err == nil {
		t.Fatal("missing --reason must exit 1")
	}
}

func TestRunReplayDLQRejectsInvalidSince(t *testing.T) {
	for _, since := range []string{"", "2026-12-01", "мусор"} {
		if err := run([]string{"replay-dlq", "--reason", "bad_doi", "--since", since}); err == nil {
			t.Errorf("--since %q must exit 1", since)
		}
	}
}

func TestRunUnknownSubcommandStillFails(t *testing.T) {
	err := run([]string{"replay-everything"})
	if err == nil || !strings.Contains(err.Error(), "unknown subcommand") {
		t.Fatalf("want unknown subcommand error, got %v", err)
	}
}

func TestRunReplayDLQDryRunOnEmptyDLQExitsZero(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "dlq.papers"))
	if err != nil {
		t.Fatalf("kfake cluster: %v", err)
	}
	defer c.Close()
	t.Setenv("KAFKA_BROKERS", strings.Join(c.ListenAddrs(), ","))
	t.Setenv("SCHEMA_REGISTRY_URL", "http://127.0.0.1:1") // nothing to decode, so it is never called
	t.Setenv("HARVESTER_DB_DSN", "")
	t.Setenv("DATABASE_URL", "")

	if err := run([]string{"replay-dlq", "--reason", "bad_doi", "--since", "2026-12-01T00:00:00Z", "--dry-run", "--max", "10"}); err != nil {
		t.Fatalf("dry-run over an empty DLQ must exit 0, got %v", err)
	}
}
