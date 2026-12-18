package scheduler

import (
	"reflect"
	"testing"

	"github.com/scipulse/scipulse/services/harvester-go/internal/registry"
	"github.com/scipulse/scipulse/services/harvester-go/internal/source"
)

func snapshotFixture() registry.Snapshot {
	return registry.Snapshot{Projects: []registry.Project{
		{ID: 1, Slug: "zeta", Priority: 3, Status: "active", Topics: []string{"T3"},
			Repos: []registry.Repo{{FullName: "org/zeta"}}},
		{ID: 2, Slug: "alpha", Priority: 1, Status: "active", Keywords: []string{"neutrino"},
			Repos: []registry.Repo{{FullName: "org/alpha", IsPrimary: true}, {FullName: "org/alpha-tools"}}},
		{ID: 3, Slug: "beta", Priority: 1, Status: "paused", Keywords: []string{"x"}},
		{ID: 4, Slug: "bare", Priority: 2, Status: "active"}, // no selector: no OpenAlex/GitHub job
		{ID: 5, Slug: "dash", Priority: 2, Status: "active", Topics: []string{"T9"}},
	}}
}

func scopesOf(jobs []source.Job, sourceName string) []string {
	var out []string
	for _, j := range jobs {
		if j.Source == sourceName {
			out = append(out, j.Scope())
		}
	}
	return out
}

func TestBuildOrdersByPriorityAndSkipsPausedAndSelectorless(t *testing.T) {
	jobs := Build(snapshotFixture(), []string{"openalex"})

	// General job first, then active projects by priority (1 first, then slug); paused and bare are absent.
	want := []string{"default", "alpha", "dash", "zeta"}
	if got := scopesOf(jobs, "openalex"); !reflect.DeepEqual(got, want) {
		t.Fatalf("scopes: got %v, want %v", got, want)
	}
}

// INSPIRE searches keywords only, so a project with topics alone gets no INSPIRE job;
// OpenAlex still filters by topics.
func TestBuildInspireNeedsKeywords(t *testing.T) {
	snap := snapshotFixture()
	snap.Projects = append(snap.Projects, registry.Project{ID: 6, Slug: "blank", Priority: 2, Status: "active", Keywords: []string{" "}})
	jobs := Build(snap, []string{"openalex", "inspire"})
	if got, want := scopesOf(jobs, "inspire"), []string{"default", "alpha"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("inspire scopes: got %v, want %v", got, want)
	}
	if got, want := scopesOf(jobs, "openalex"), []string{"default", "alpha", "blank", "dash", "zeta"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("openalex scopes: got %v, want %v", got, want)
	}
}

func TestBuildFillsProjectFields(t *testing.T) {
	jobs := Build(snapshotFixture(), []string{"openalex", "github"})
	byScope := map[string]source.Job{}
	for _, j := range jobs {
		if j.Source == "openalex" {
			byScope[j.Scope()] = j
		}
	}

	alpha := byScope["alpha"]
	if alpha.Source != "openalex" || alpha.Project != "alpha" || !reflect.DeepEqual(alpha.Keywords, []string{"neutrino"}) {
		t.Fatalf("alpha job: %+v", alpha)
	}
	if len(alpha.Topics) != 0 {
		t.Fatalf("alpha has no topics, got %v", alpha.Topics)
	}
	// Repos of a job keep the order of the snapshot, which puts the primary repository first.
	var gh source.Job
	for _, j := range jobs {
		if j.Source == "github" && j.Project == "alpha" {
			gh = j
		}
	}
	if !reflect.DeepEqual(gh.Repos, []string{"org/alpha", "org/alpha-tools"}) {
		t.Fatalf("github repos of alpha: %v", gh.Repos)
	}
}

func TestBuildSkipsProjectsForArxivAndKeepsItsGeneralJob(t *testing.T) {
	jobs := Build(snapshotFixture(), []string{"arxiv"})
	if len(jobs) != 1 || jobs[0].Source != "arxiv" || jobs[0].Project != "" {
		t.Fatalf("arXiv must get only its general job, got %+v", jobs)
	}
}

func TestBuildWithoutSnapshotIsGeneralJobsOnly(t *testing.T) {
	jobs := Build(registry.Snapshot{}, []string{"openalex", "arxiv", " openalex ", ""})
	if len(jobs) != 2 {
		t.Fatalf("one general job per distinct source, got %+v", jobs)
	}
	if jobs[0].Source != "openalex" || jobs[1].Source != "arxiv" || jobs[0].Scope() != "default" {
		t.Fatalf("unexpected general jobs: %+v", jobs)
	}
}

func TestBySourceGroupsJobs(t *testing.T) {
	jobs := Build(snapshotFixture(), []string{"openalex", "arxiv"})
	grouped := BySource(jobs)
	if len(grouped["arxiv"]) != 1 {
		t.Fatalf("arxiv group: %+v", grouped["arxiv"])
	}
	if len(grouped["openalex"]) != len(scopesOf(jobs, "openalex")) {
		t.Fatalf("openalex group does not match its jobs")
	}
}

func TestBuildGHArchiveIsOneGlobalJobWithUnionOfRepos(t *testing.T) {
	snap := snapshotFixture()
	snap.Projects = append(snap.Projects,
		registry.Project{ID: 6, Slug: "dup", Priority: 4, Status: "active", Repos: []registry.Repo{{FullName: "ORG/Alpha"}, {FullName: "org/new"}}},
		registry.Project{ID: 7, Slug: "off", Priority: 1, Status: "paused", Repos: []registry.Repo{{FullName: "org/paused"}}},
	)
	jobs := Build(snap, []string{"gharchive"})
	if len(jobs) != 1 {
		t.Fatalf("jobs = %+v, want exactly one", jobs)
	}
	j := jobs[0]
	want := []string{"org/alpha", "org/alpha-tools", "org/zeta", "org/new"}
	if j.Source != "gharchive" || j.Scope() != "global" || !reflect.DeepEqual(j.Repos, want) {
		t.Fatalf("job = %+v, want scope global and repos %v", j, want)
	}

	// No repositories at all: no job, so nothing is downloaded.
	if jobs := Build(registry.Snapshot{Projects: []registry.Project{{ID: 1, Slug: "x", Status: "active"}}}, []string{"gharchive"}); len(jobs) != 0 {
		t.Fatalf("jobs without repos = %+v", jobs)
	}
}
