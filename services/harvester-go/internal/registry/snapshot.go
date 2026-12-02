// Package registry keeps an in-memory snapshot of tracked projects and their repositories,
// built from the CDC topics of the registry database (cdc.registry.public.*).
package registry

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// Topics read by the snapshot. Other registry tables are not needed by the harvester.
const (
	TopicProjects = "cdc.registry.public.tracked_projects"
	TopicRepos    = "cdc.registry.public.project_repos"
)

// Project is one tracked project of the snapshot together with its repositories.
type Project struct {
	ID       int64
	Slug     string
	Name     string
	Keywords []string
	Topics   []string
	Priority int    // 1 is collected first
	Status   string // "active" or "paused"
	Repos    []Repo
}

// Repo is a GitHub repository bound to a project. FullName is owner/name.
type Repo struct {
	ID        int64
	FullName  string
	IsPrimary bool
}

// Snapshot is a read-only view of the registry, projects ordered by ID.
type Snapshot struct {
	Projects []Project
}

// projectRow and repoRow are the decoded state of one row, before it is joined into a Snapshot.
type projectRow struct {
	id       int64
	slug     string
	name     string
	keywords []string
	topics   []string
	priority int
	status   string
}

type repoRow struct {
	id        int64
	projectID int64
	fullName  string
	isPrimary bool
}

// Store applies CDC changes to the snapshot. It is safe for concurrent use: the Kafka reader
// applies changes while the scheduler takes snapshots.
type Store struct {
	mu       sync.RWMutex
	projects map[int64]projectRow
	repos    map[int64]repoRow
}

// NewStore creates an empty Store.
func NewStore() *Store {
	return &Store{
		projects: make(map[int64]projectRow),
		repos:    make(map[int64]repoRow),
	}
}

// applyProject stores the latest version of a project row. A nil row is a delete.
// The last version applied for an id wins.
func (s *Store) applyProject(id int64, row *projectRow) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if row == nil {
		delete(s.projects, id)
		return nil
	}
	if row.id != id {
		return fmt.Errorf("registry: project key %d does not match row id %d", id, row.id)
	}
	if row.slug == "" {
		return fmt.Errorf("registry: project %d has an empty slug", id)
	}
	s.projects[id] = *row
	return nil
}

// applyRepo stores the latest version of a repository row. A nil row is a delete.
func (s *Store) applyRepo(id int64, row *repoRow) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if row == nil {
		delete(s.repos, id)
		return nil
	}
	if row.id != id {
		return fmt.Errorf("registry: repo key %d does not match row id %d", id, row.id)
	}
	if row.fullName == "" {
		return fmt.Errorf("registry: repo %d has an empty name", id)
	}
	s.repos[id] = *row
	return nil
}

// Snapshot joins projects and repositories. Repositories whose project is absent are dropped,
// so a project delete also removes its repositories even if their delete events arrive later.
func (s *Store) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()

	byProject := make(map[int64][]Repo)
	for _, r := range s.repos {
		if _, ok := s.projects[r.projectID]; !ok {
			continue
		}
		byProject[r.projectID] = append(byProject[r.projectID], Repo{ID: r.id, FullName: r.fullName, IsPrimary: r.isPrimary})
	}

	ids := make([]int64, 0, len(s.projects))
	for id := range s.projects {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	out := Snapshot{Projects: make([]Project, 0, len(ids))}
	for _, id := range ids {
		p := s.projects[id]
		repos := byProject[id]
		sort.Slice(repos, func(i, j int) bool {
			if repos[i].IsPrimary != repos[j].IsPrimary {
				return repos[i].IsPrimary
			}
			return repos[i].ID < repos[j].ID
		})
		out.Projects = append(out.Projects, Project{
			ID:       p.id,
			Slug:     p.slug,
			Name:     p.name,
			Keywords: append([]string(nil), p.keywords...),
			Topics:   append([]string(nil), p.topics...),
			Priority: p.priority,
			Status:   p.status,
			Repos:    repos,
		})
	}
	return out
}

// Len reports the number of projects and repositories currently held (for logs and metrics).
func (s *Store) Len() (projects, repos int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.projects), len(s.repos)
}

// Decoder turns a Confluent wire-format payload into target (a map[string]any for CDC rows).
type Decoder func(ctx context.Context, wire []byte, target any) error

// Apply decodes one CDC message and applies it to the store.
//
// key is the wire-format primary key ({"id": ...}). value is the unwrapped row; an empty value
// (Kafka tombstone) or a row with __deleted="true" deletes the record. Other topics are rejected.
func (s *Store) Apply(ctx context.Context, topic string, key, value []byte, decode Decoder) error {
	if topic != TopicProjects && topic != TopicRepos {
		return fmt.Errorf("registry: unexpected topic %q", topic)
	}
	if len(key) == 0 {
		return errors.New("registry: message without key")
	}
	var k map[string]any
	if err := decode(ctx, key, &k); err != nil {
		return fmt.Errorf("registry: decode key of %s: %w", topic, err)
	}
	id, ok := int64Field(k, "id")
	if !ok {
		return fmt.Errorf("registry: key of %s has no id", topic)
	}

	if len(value) == 0 {
		return s.applyDelete(topic, id)
	}
	var v map[string]any
	if err := decode(ctx, value, &v); err != nil {
		return fmt.Errorf("registry: decode value of %s id %d: %w", topic, id, err)
	}
	if str(v, "__deleted") == "true" {
		return s.applyDelete(topic, id)
	}
	if topic == TopicProjects {
		row, err := projectFromRow(id, v)
		if err != nil {
			return err
		}
		return s.applyProject(id, &row)
	}
	row, err := repoFromRow(id, v)
	if err != nil {
		return err
	}
	return s.applyRepo(id, &row)
}

func (s *Store) applyDelete(topic string, id int64) error {
	if topic == TopicProjects {
		return s.applyProject(id, nil)
	}
	return s.applyRepo(id, nil)
}

func projectFromRow(id int64, v map[string]any) (projectRow, error) {
	status := str(v, "status")
	if status != "active" && status != "paused" {
		return projectRow{}, fmt.Errorf("registry: project %d has unknown status %q", id, status)
	}
	return projectRow{
		id:       id,
		slug:     str(v, "slug"),
		name:     str(v, "name"),
		keywords: strs(v, "keywords"),
		topics:   strs(v, "topics"),
		priority: int(int64Or(v, "priority", 3)),
		status:   status,
	}, nil
}

func repoFromRow(id int64, v map[string]any) (repoRow, error) {
	projectID, ok := int64Field(v, "project_id")
	if !ok {
		return repoRow{}, fmt.Errorf("registry: repo %d has no project_id", id)
	}
	return repoRow{
		id:        id,
		projectID: projectID,
		fullName:  str(v, "github_full_name"),
		isPrimary: boolField(v, "is_primary"),
	}, nil
}
