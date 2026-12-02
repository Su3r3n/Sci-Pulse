package registry

import (
	"context"
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestCatchUpDone(t *testing.T) {
	reached := map[string]*partitionPos{
		"projects/0": {next: 10, hw: 10},
		"repos/0":    {next: 4, hw: 4},
	}
	behind := map[string]*partitionPos{
		"projects/0": {next: 10, hw: 10},
		"repos/0":    {next: 4, hw: 9},
	}
	realErr := errors.New("broker unreachable")

	tests := []struct {
		name  string
		errs  []kgo.FetchError
		track map[string]*partitionPos
		want  bool
	}{
		{
			name:  "empty idle poll with deadline error completes",
			errs:  []kgo.FetchError{{Topic: TopicProjects, Partition: 0, Err: context.DeadlineExceeded}},
			track: reached,
			want:  true,
		},
		{
			name:  "idle poll with canceled error completes",
			errs:  []kgo.FetchError{{Err: context.Canceled}},
			track: reached,
			want:  true,
		},
		{
			name:  "empty topics with no partition seen complete on idle poll",
			errs:  []kgo.FetchError{{Err: context.DeadlineExceeded}},
			track: map[string]*partitionPos{},
			want:  true,
		},
		{
			name:  "real fetch error does not complete",
			errs:  []kgo.FetchError{{Topic: TopicRepos, Partition: 0, Err: realErr}},
			track: reached,
			want:  false,
		},
		{
			name:  "real error next to idle expiry does not complete",
			errs:  []kgo.FetchError{{Err: context.DeadlineExceeded}, {Topic: TopicRepos, Err: realErr}},
			track: reached,
			want:  false,
		},
		{
			name:  "partition below high watermark does not complete",
			errs:  []kgo.FetchError{{Err: context.DeadlineExceeded}},
			track: behind,
			want:  false,
		},
		{
			name:  "records read to high watermark without errors complete",
			errs:  nil,
			track: reached,
			want:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := catchUpDone(tt.errs, tt.track); got != tt.want {
				t.Fatalf("catchUpDone = %v, want %v", got, tt.want)
			}
		})
	}
}
