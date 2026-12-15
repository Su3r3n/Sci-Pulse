package registry

import (
	"context"
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestCatchUpDone(t *testing.T) {
	ends := map[string]offsetRange{
		"cdc.registry.public.tracked_projects/0": {start: 0, end: 10},
		"cdc.registry.public.project_repos/0":    {start: 0, end: 4},
	}
	reached := map[string]*partitionPos{
		"cdc.registry.public.tracked_projects/0": {next: 10},
		"cdc.registry.public.project_repos/0":    {next: 4},
	}
	behind := map[string]*partitionPos{
		"cdc.registry.public.tracked_projects/0": {next: 10},
		"cdc.registry.public.project_repos/0":    {next: 2},
	}
	realErr := errors.New("broker unreachable")

	tests := []struct {
		name  string
		errs  []kgo.FetchError
		track map[string]*partitionPos
		ends  map[string]offsetRange
		want  bool
	}{
		{
			name:  "idle poll with deadline error completes when all partitions are read",
			errs:  []kgo.FetchError{{Topic: TopicProjects, Partition: 0, Err: context.DeadlineExceeded}},
			track: reached,
			ends:  ends,
			want:  true,
		},
		{
			name:  "idle poll with canceled error completes",
			errs:  []kgo.FetchError{{Err: context.Canceled}},
			track: reached,
			ends:  ends,
			want:  true,
		},
		{
			name:  "empty partitions complete without records",
			errs:  []kgo.FetchError{{Err: context.DeadlineExceeded}},
			track: map[string]*partitionPos{},
			ends: map[string]offsetRange{
				"cdc.registry.public.tracked_projects/0": {start: 0, end: 0},
				"cdc.registry.public.project_repos/0":    {start: 7, end: 7},
			},
			want: true,
		},
		{
			name:  "real fetch error does not complete",
			errs:  []kgo.FetchError{{Topic: TopicRepos, Partition: 0, Err: realErr}},
			track: reached,
			ends:  ends,
			want:  false,
		},
		{
			name:  "real error next to idle expiry does not complete",
			errs:  []kgo.FetchError{{Err: context.DeadlineExceeded}, {Topic: TopicRepos, Err: realErr}},
			track: reached,
			ends:  ends,
			want:  false,
		},
		{
			name:  "partition below end offset does not complete",
			errs:  []kgo.FetchError{{Err: context.DeadlineExceeded}},
			track: behind,
			ends:  ends,
			want:  false,
		},
		{
			name:  "partition with no record read does not complete",
			errs:  nil,
			track: map[string]*partitionPos{},
			ends:  ends,
			want:  false,
		},
		{
			name:  "records read to end offset without errors complete",
			errs:  nil,
			track: reached,
			ends:  ends,
			want:  true,
		},
		{
			name:  "compacted partition starting above zero completes at its end",
			errs:  nil,
			track: map[string]*partitionPos{"cdc.registry.public.tracked_projects/0": {next: 10}, "cdc.registry.public.project_repos/0": {next: 4}},
			ends: map[string]offsetRange{
				"cdc.registry.public.tracked_projects/0": {start: 5, end: 10},
				"cdc.registry.public.project_repos/0":    {start: 0, end: 4},
			},
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := catchUpDone(tt.errs, tt.track, tt.ends); got != tt.want {
				t.Fatalf("catchUpDone = %v, want %v (lagging: %q)", got, tt.want, firstLagging(tt.track, tt.ends))
			}
		})
	}
}
