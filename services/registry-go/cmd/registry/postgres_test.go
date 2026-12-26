package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/scipulse/scipulse/services/common-go/obs"
	reghttp "github.com/scipulse/scipulse/services/registry-go/internal/http"
	"github.com/scipulse/scipulse/services/registry-go/internal/model"
	"github.com/scipulse/scipulse/services/registry-go/internal/repository"
	"github.com/scipulse/scipulse/services/registry-go/internal/service"
)

// The tests below run the real chain (HTTP router, service, SQL) against PostgreSQL. REGISTRY_TEST_DSN must point to
// a server where the user may create databases; every test works in its own temporary database, so existing data on
// that server is not touched. Without the variable the tests are skipped; CI sets it in the registry-sql job.
const (
	testDSNEnv = "REGISTRY_TEST_DSN"
	testAPIKey = "test-key"
)

type api struct {
	t    *testing.T
	url  string
	pool *pgxpool.Pool
}

func newAPI(t *testing.T) *api {
	t.Helper()
	dsn := os.Getenv(testDSNEnv)
	if dsn == "" {
		t.Skipf("%s is not set", testDSNEnv)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	adminCfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse %s: %v", testDSNEnv, err)
	}
	admin, err := pgx.ConnectConfig(ctx, adminCfg)
	if err != nil {
		t.Fatalf("connect to postgres: %v", err)
	}
	name := fmt.Sprintf("registry_test_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		if _, err := admin.Exec(c, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
			t.Errorf("drop database %s: %v", name, err)
		}
		_ = admin.Close(c)
	})

	dbURL := fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		adminCfg.Host, adminCfg.Port, adminCfg.User, adminCfg.Password, name)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// Twice: a service restart must accept an already migrated database.
	for i := 0; i < 2; i++ {
		if err := runMigrations(dbURL, logger); err != nil {
			t.Fatalf("runMigrations, pass %d: %v", i+1, err)
		}
	}
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}
	t.Cleanup(pool.Close)

	srv := httptest.NewServer(reghttp.NewRouter(reghttp.RouterOptions{
		Service:      service.NewRegistryService(repository.NewPostgresRepository(pool)),
		APIKey:       testAPIKey,
		Logger:       logger,
		PromRegistry: obs.NewRegistry(),
	}))
	t.Cleanup(srv.Close)
	return &api{t: t, url: srv.URL, pool: pool}
}

// send returns an error instead of failing the test, so it may be used from other goroutines.
func (a *api) send(key, method, path string, body any) (int, []byte, error) {
	var rd io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		rd = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, a.url+path, rd)
	if err != nil {
		return 0, nil, err
	}
	if key != "" {
		req.Header.Set("X-API-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, err
}

// call sends an authenticated request, checks the status and decodes the body into out when it is not nil.
func (a *api) call(method, path string, body any, want int, out any) {
	a.t.Helper()
	status, raw, err := a.send(testAPIKey, method, path, body)
	if err != nil {
		a.t.Fatalf("%s %s: %v", method, path, err)
	}
	if status != want {
		a.t.Fatalf("%s %s: status %d, want %d, body %s", method, path, status, want, raw)
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			a.t.Fatalf("%s %s: decode %s: %v", method, path, raw, err)
		}
	}
}

// problem expects an error response and returns the field of its first error.
func (a *api) problem(method, path string, body any, want int) string {
	a.t.Helper()
	var p model.ProblemDetail
	a.call(method, path, body, want, &p)
	if p.Status != want || len(p.Errors) == 0 {
		a.t.Fatalf("%s %s: unexpected problem %+v", method, path, p)
	}
	return p.Errors[0].Field
}

func (a *api) project(slug string, extra map[string]any) model.Project {
	a.t.Helper()
	body := map[string]any{"slug": slug, "name": "Project " + slug}
	for k, v := range extra {
		body[k] = v
	}
	var p model.Project
	a.call(http.MethodPost, "/api/v1/projects", body, http.StatusCreated, &p)
	return p
}

func (a *api) count(query string, args ...any) int {
	a.t.Helper()
	var n int
	if err := a.pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		a.t.Fatalf("%s: %v", query, err)
	}
	return n
}

func projectPath(id int64) string { return fmt.Sprintf("/api/v1/projects/%d", id) }

func TestPostgresProjectCRUD(t *testing.T) {
	a := newAPI(t)

	p := a.project("root", map[string]any{"description": "framework", "keywords": []string{"ROOT", "it's \"quoted\""}})
	if p.ID == 0 || p.Priority != 3 || p.Status != model.ProjectStatusActive || p.CreatedAt.IsZero() {
		t.Fatalf("defaults of a new project: %+v", p)
	}
	if len(p.Keywords) != 2 || p.Keywords[1] != "it's \"quoted\"" || p.Topics == nil {
		t.Fatalf("arrays of a new project: %+v", p)
	}

	var upd model.Project
	a.call(http.MethodPatch, projectPath(p.ID), map[string]any{"name": "ROOT 6", "priority": 1, "status": "paused", "topics": []string{"hep"}}, http.StatusOK, &upd)
	if upd.Name != "ROOT 6" || upd.Priority != 1 || upd.Status != model.ProjectStatusPaused || len(upd.Topics) != 1 {
		t.Fatalf("updated fields: %+v", upd)
	}
	if upd.Slug != "root" || upd.Description == nil || *upd.Description != "framework" || len(upd.Keywords) != 2 {
		t.Fatalf("PATCH changed fields that were not sent: %+v", upd)
	}
	if !upd.UpdatedAt.After(p.UpdatedAt) || !upd.CreatedAt.Equal(p.CreatedAt) {
		t.Fatalf("timestamps: before %+v, after %+v", p, upd)
	}

	a.call(http.MethodPatch, projectPath(p.ID), map[string]any{"description": nil}, http.StatusOK, &upd)
	var got model.ProjectDetail
	a.call(http.MethodGet, projectPath(p.ID), nil, http.StatusOK, &got)
	if got.Description != nil || got.Name != "ROOT 6" || got.Repos == nil || got.Institutions == nil {
		t.Fatalf("project after description=null: %+v", got)
	}

	a.call(http.MethodDelete, projectPath(p.ID), nil, http.StatusNoContent, nil)
	a.problem(http.MethodGet, projectPath(p.ID), nil, http.StatusNotFound)
	a.problem(http.MethodDelete, projectPath(p.ID), nil, http.StatusNotFound)
}

func TestPostgresListFilterAndCursor(t *testing.T) {
	a := newAPI(t)
	for i := 1; i <= 5; i++ {
		status := "active"
		if i%2 == 0 {
			status = "paused"
		}
		a.project(fmt.Sprintf("p-%d", i), map[string]any{"status": status})
	}

	list := func(query string) ([]string, *int64) {
		var res model.ListProjectsResponse
		a.call(http.MethodGet, "/api/v1/projects?"+query, nil, http.StatusOK, &res)
		slugs := []string{}
		for _, p := range res.Items {
			slugs = append(slugs, p.Slug)
		}
		return slugs, res.NextCursor
	}

	var all []string
	query := "limit=2"
	for page := 0; page < 3; page++ {
		slugs, next := list(query)
		all = append(all, slugs...)
		if (next == nil) != (page == 2) {
			t.Fatalf("page %d: next_cursor %v", page, next)
		}
		if next != nil {
			query = fmt.Sprintf("limit=2&cursor=%d", *next)
		}
	}
	if fmt.Sprint(all) != "[p-1 p-2 p-3 p-4 p-5]" {
		t.Fatalf("pages gave %v", all)
	}
	if slugs, next := list("status=paused"); fmt.Sprint(slugs) != "[p-2 p-4]" || next != nil {
		t.Fatalf("status=paused gave %v, next %v", slugs, next)
	}
}

func TestPostgresErrorStatuses(t *testing.T) {
	a := newAPI(t)
	p := a.project("rucio", nil)
	other := a.project("xrootd", nil)
	repos := projectPath(p.ID) + "/repos"
	a.call(http.MethodPost, repos, map[string]any{"github_full_name": "rucio/rucio"}, http.StatusCreated, nil)
	a.call(http.MethodPost, "/api/v1/institutions", map[string]any{"name": "CERN", "ror_id": "https://ror.org/01ggx4157"}, http.StatusCreated, nil)

	for _, tc := range []struct {
		name, method, path string
		body               map[string]any
		status             int
		field              string
	}{
		{"bad slug", http.MethodPost, "/api/v1/projects", map[string]any{"slug": "Bad Slug", "name": "x"}, 400, "slug"},
		{"bad priority", http.MethodPatch, projectPath(p.ID), map[string]any{"priority": 9}, 400, "priority"},
		{"bad repository name", http.MethodPost, repos, map[string]any{"github_full_name": "rucio"}, 400, "github_full_name"},
		{"slug taken on create", http.MethodPost, "/api/v1/projects", map[string]any{"slug": "rucio", "name": "x"}, 409, "slug"},
		{"slug taken on update", http.MethodPatch, projectPath(other.ID), map[string]any{"slug": "rucio"}, 409, "slug"},
		{"repository of another project", http.MethodPost, projectPath(other.ID) + "/repos", map[string]any{"github_full_name": "rucio/rucio"}, 409, "github_full_name"},
		{"institution ror_id taken", http.MethodPost, "/api/v1/institutions", map[string]any{"name": "x", "ror_id": "https://ror.org/01ggx4157"}, 409, "ror_id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sub := &api{t: t, url: a.url, pool: a.pool}
			if field := sub.problem(tc.method, tc.path, tc.body, tc.status); field != tc.field {
				t.Fatalf("error field %q, want %q", field, tc.field)
			}
		})
	}

	const missing = "/api/v1/projects/999999"
	a.problem(http.MethodPatch, missing, map[string]any{"name": "x"}, http.StatusNotFound)
	a.problem(http.MethodPatch, missing, map[string]any{}, http.StatusNotFound)
	a.problem(http.MethodGet, missing+"/repos", nil, http.StatusNotFound)
	a.problem(http.MethodPost, missing+"/repos", map[string]any{"github_full_name": "a/b"}, http.StatusNotFound)
	a.problem(http.MethodPut, projectPath(p.ID)+"/institutions/999999", nil, http.StatusNotFound)

	for _, key := range []string{"", "wrong"} {
		status, raw, err := a.send(key, http.MethodDelete, projectPath(p.ID), nil)
		if err != nil || status != http.StatusUnauthorized {
			t.Fatalf("DELETE with key %q: status %d, body %s, err %v", key, status, raw, err)
		}
	}
	if n := a.count("SELECT count(*) FROM tracked_projects"); n != 2 {
		t.Fatalf("%d projects after rejected requests, want 2", n)
	}
}

func TestPostgresSinglePrimaryRepo(t *testing.T) {
	a := newAPI(t)
	p := a.project("root", nil)
	repos := projectPath(p.ID) + "/repos"
	primary := func() []string {
		var list []model.Repo
		a.call(http.MethodGet, repos, nil, http.StatusOK, &list)
		var names []string
		for _, r := range list {
			if r.IsPrimary {
				names = append(names, r.GitHubFullName)
			}
		}
		return names
	}

	for _, name := range []string{"root-project/root", "root-project/cling"} {
		a.call(http.MethodPost, repos, map[string]any{"github_full_name": name, "is_primary": true}, http.StatusCreated, nil)
		if got := primary(); len(got) != 1 || got[0] != name {
			t.Fatalf("primary after adding %s: %v", name, got)
		}
	}
	// The failed insert must not leave the project without its primary repository.
	a.problem(http.MethodPost, repos, map[string]any{"github_full_name": "root-project/root", "is_primary": true}, http.StatusConflict)
	if got := primary(); len(got) != 1 || got[0] != "root-project/cling" {
		t.Fatalf("primary after a rejected insert: %v", got)
	}

	const parallel = 8
	var wg sync.WaitGroup
	errs := make(chan error, parallel)
	for i := 0; i < parallel; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, raw, err := a.send(testAPIKey, http.MethodPost, repos,
				map[string]any{"github_full_name": fmt.Sprintf("root-project/r%d", i), "is_primary": true})
			if err != nil || status != http.StatusCreated {
				errs <- fmt.Errorf("parallel insert %d: status %d, body %s, err %v", i, status, raw, err)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if got := primary(); len(got) != 1 {
		t.Fatalf("primary after parallel inserts: %v", got)
	}
}

func TestPostgresCascadeAndInstitutionLinks(t *testing.T) {
	a := newAPI(t)
	p := a.project("root", nil)
	keep := a.project("rucio", nil)
	var inst model.Institution
	a.call(http.MethodPost, "/api/v1/institutions", map[string]any{"name": "CERN", "country": "ch"}, http.StatusCreated, &inst)
	if inst.Country == nil || *inst.Country != "CH" {
		t.Fatalf("institution: %+v", inst)
	}
	for _, proj := range []model.Project{p, keep} {
		a.call(http.MethodPost, projectPath(proj.ID)+"/repos", map[string]any{"github_full_name": proj.Slug + "/" + proj.Slug}, http.StatusCreated, nil)
		link := fmt.Sprintf("%s/institutions/%d", projectPath(proj.ID), inst.ID)
		a.call(http.MethodPut, link, nil, http.StatusNoContent, nil)
		a.call(http.MethodPut, link, nil, http.StatusNoContent, nil) // idempotent
	}
	var detail model.ProjectDetail
	a.call(http.MethodGet, projectPath(p.ID), nil, http.StatusOK, &detail)
	if len(detail.Repos) != 1 || len(detail.Institutions) != 1 || detail.Institutions[0].Name != "CERN" {
		t.Fatalf("project detail: %+v", detail)
	}

	// A repository is removed only through its own project.
	repoPath := fmt.Sprintf("/repos/%d", detail.Repos[0].ID)
	a.problem(http.MethodDelete, projectPath(keep.ID)+repoPath, nil, http.StatusNotFound)

	a.call(http.MethodDelete, projectPath(p.ID), nil, http.StatusNoContent, nil)
	for _, table := range []string{"project_repos", "project_institutions"} {
		if n := a.count("SELECT count(*) FROM "+table+" WHERE project_id = $1", p.ID); n != 0 {
			t.Errorf("%s: %d rows of the deleted project", table, n)
		}
		if n := a.count("SELECT count(*) FROM "+table+" WHERE project_id = $1", keep.ID); n != 1 {
			t.Errorf("%s: %d rows of the other project, want 1", table, n)
		}
	}
	var insts []model.Institution
	a.call(http.MethodGet, "/api/v1/institutions", nil, http.StatusOK, &insts)
	if len(insts) != 1 {
		t.Fatalf("institutions after project deletion: %+v", insts)
	}

	link := fmt.Sprintf("%s/institutions/%d", projectPath(keep.ID), inst.ID)
	a.call(http.MethodDelete, link, nil, http.StatusNoContent, nil)
	a.problem(http.MethodDelete, link, nil, http.StatusNotFound)
}

func TestPostgresPublicationForCDC(t *testing.T) {
	a := newAPI(t)
	if n := a.count("SELECT count(*) FROM pg_publication_tables WHERE pubname = 'dbz_registry'"); n != 4 {
		t.Errorf("publication dbz_registry has %d tables, want 4", n)
	}
	if n := a.count(`SELECT count(*) FROM pg_class WHERE relreplident = 'f' AND relname IN
		('tracked_projects', 'project_repos', 'institutions', 'project_institutions')`); n != 4 {
		t.Errorf("%d tables with REPLICA IDENTITY FULL, want 4", n)
	}
}
