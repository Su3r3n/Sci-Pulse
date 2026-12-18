// Package scheduler turns a registry snapshot into harvest jobs for the enabled sources.
package scheduler

import (
	"sort"
	"strings"

	"github.com/scipulse/scipulse/services/harvester-go/internal/registry"
	"github.com/scipulse/scipulse/services/harvester-go/internal/source"
)

// projectSources are the sources whose Job fields select project data: OpenAlex and INSPIRE filter by
// Topics and Keywords, the GitHub-based sources by Repos. arXiv is not project-based: its Topics are OAI
// set names and a project must not add a set (that would multiply the same OAI requests per project).
var projectSources = map[string]bool{
	"openalex":  true,
	"inspire":   true,
	"github":    true,
	"gharchive": true,
	"zenodo":    true,
}

// Build returns the jobs of one harvest pass for sources, from snap.
//
// For every source there is first the general job (empty Project), as before the registry existed.
// Then, for project-based sources, one job per active project ordered by priority (1 first, then slug).
// Paused projects are skipped. A project without a selector for its source (no topics or keywords for
// OpenAlex/INSPIRE, no repositories for the GitHub-based sources) gets no job: without one the source
// would fetch its whole stream under the project's scope.
func Build(snap registry.Snapshot, sources []string) []source.Job {
	projects := activeByPriority(snap.Projects)

	var out []source.Job
	seen := make(map[string]bool)
	for _, raw := range sources {
		name := strings.TrimSpace(raw)
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true

		if name == "gharchive" {
			// One global job: an hour file is read once for all projects, not once per project.
			if job, ok := globalGHArchiveJob(projects); ok {
				out = append(out, job)
			}
			continue
		}
		out = append(out, source.Job{Source: name})
		if !projectSources[name] {
			continue
		}
		for _, p := range projects {
			job := projectJob(name, p)
			if !hasSelector(name, job) {
				continue
			}
			out = append(out, job)
		}
	}
	return out
}

// BySource groups jobs by their Source field, the shape runner.Config.Jobs expects.
func BySource(jobs []source.Job) map[string][]source.Job {
	out := make(map[string][]source.Job)
	for _, j := range jobs {
		out[j.Source] = append(out[j.Source], j)
	}
	return out
}

func activeByPriority(all []registry.Project) []registry.Project {
	projects := make([]registry.Project, 0, len(all))
	for _, p := range all {
		if p.Status == "paused" {
			continue
		}
		projects = append(projects, p)
	}
	sort.SliceStable(projects, func(i, j int) bool {
		if projects[i].Priority != projects[j].Priority {
			return projects[i].Priority < projects[j].Priority
		}
		return projects[i].Slug < projects[j].Slug
	})
	return projects
}

func projectJob(sourceName string, p registry.Project) source.Job {
	repos := make([]string, 0, len(p.Repos))
	for _, r := range p.Repos {
		repos = append(repos, r.FullName)
	}
	return source.Job{
		Source:   sourceName,
		Project:  p.Slug,
		Topics:   append([]string(nil), p.Topics...),
		Keywords: append([]string(nil), p.Keywords...),
		Repos:    repos,
	}
}

func hasSelector(sourceName string, job source.Job) bool {
	switch sourceName {
	case "openalex":
		return len(job.Topics)+len(job.Keywords) > 0
	case "inspire":
		// INSPIRE searches keywords only (topics as full-text phrases were far too broad, H3 2026-12-15);
		// a project without keywords would fall back to the general query, so it gets no INSPIRE job.
		return hasNonBlank(job.Keywords)
	default:
		return len(job.Repos) > 0
	}
}

func hasNonBlank(values []string) bool {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return true
		}
	}
	return false
}

// GHArchiveScope is the cursor scope of the single GH Archive job.
const GHArchiveScope = "global"

// globalGHArchiveJob builds the one GH Archive job: its Repos are the union of the repositories of the
// active projects (compared without case, first spelling kept). GH Archive files hold the events of all
// of GitHub, so a job per project would scan every hour file once per project. Without any repository
// there is no job and nothing is downloaded.
func globalGHArchiveJob(projects []registry.Project) (source.Job, bool) {
	var repos []string
	seen := make(map[string]bool)
	for _, p := range projects {
		for _, r := range p.Repos {
			name := strings.TrimSpace(r.FullName)
			key := strings.ToLower(name)
			if name == "" || seen[key] {
				continue
			}
			seen[key] = true
			repos = append(repos, name)
		}
	}
	if len(repos) == 0 {
		return source.Job{}, false
	}
	return source.Job{Source: "gharchive", Project: GHArchiveScope, Repos: repos}, true
}
