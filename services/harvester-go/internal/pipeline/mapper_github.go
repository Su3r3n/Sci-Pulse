package pipeline

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/scipulse/scipulse/services/harvester-go/internal/source"
)

var githubReleaseURLRegex = regexp.MustCompile(`/repos/([^/]+/[^/]+)/releases/`)

type githubRepoBody struct {
	FullName   string  `json:"full_name"`
	Stars      int     `json:"stargazers_count"`
	Forks      int     `json:"forks_count"`
	OpenIssues int     `json:"open_issues_count"`
	Archived   bool    `json:"archived"`
	PushedAt   *string `json:"pushed_at"`
}

// mapGitHubRepo maps one GET /repos/{full} response to a RepoSnapshot.
func mapGitHubRepo(raw source.RawRecord) (codeMapped, *codeError) {
	var b githubRepoBody
	if err := json.Unmarshal(raw.Body, &b); err != nil {
		return codeMapped{}, newCodeError(ReasonParseError, fmt.Errorf("github repo json decode: %w", err))
	}
	full := strings.TrimSpace(b.FullName)
	if full == "" {
		return codeMapped{}, newCodeError(ReasonMissingSourceID, errors.New("github repo: full_name is empty"))
	}
	if b.PushedAt == nil {
		return codeMapped{}, newCodeError(ReasonParseError, errors.New("github repo: pushed_at is null"))
	}
	pushed, ok := parseFlexibleTime(*b.PushedAt)
	if !ok {
		return codeMapped{}, newCodeError(ReasonParseError, fmt.Errorf("github repo: bad pushed_at %q", *b.PushedAt))
	}
	rec := &RepoSnapshot{
		RepoFullName: full,
		Stars:        b.Stars,
		Forks:        b.Forks,
		OpenIssues:   b.OpenIssues,
		Archived:     b.Archived,
		PushedAt:     pushed,
		SnapshotAt:   raw.Fetched.UTC(),
	}
	return codeMapped{record: rec, name: RecordRepoSnapshot, key: full}, nil
}

type githubReleaseBody struct {
	URL         string  `json:"url"`
	TagName     string  `json:"tag_name"`
	Name        *string `json:"name"`
	Prerelease  bool    `json:"prerelease"`
	PublishedAt *string `json:"published_at"`
}

// mapGitHubRelease maps one element of GET /repos/{full}/releases to a Release.
func mapGitHubRelease(raw source.RawRecord) (codeMapped, *codeError) {
	var b githubReleaseBody
	if err := json.Unmarshal(raw.Body, &b); err != nil {
		return codeMapped{}, newCodeError(ReasonParseError, fmt.Errorf("github release json decode: %w", err))
	}
	match := githubReleaseURLRegex.FindStringSubmatch(b.URL)
	if match == nil {
		return codeMapped{}, newCodeError(ReasonParseError, fmt.Errorf("github release: cannot take repository from url %q", b.URL))
	}
	tag := strings.TrimSpace(b.TagName)
	if tag == "" {
		return codeMapped{}, newCodeError(ReasonMissingSourceID, errors.New("github release: tag_name is empty"))
	}
	if b.PublishedAt == nil || strings.TrimSpace(*b.PublishedAt) == "" {
		return codeMapped{}, newCodeError(ReasonMissingPublishedAt, errors.New("github release: published_at is null (draft)"))
	}
	published, ok := parseFlexibleTime(*b.PublishedAt)
	if !ok {
		return codeMapped{}, newCodeError(ReasonParseError, fmt.Errorf("github release: bad published_at %q", *b.PublishedAt))
	}
	rec := &Release{
		RepoFullName: match[1],
		Tag:          tag,
		Name:         b.Name,
		PublishedAt:  published,
		Prerelease:   b.Prerelease,
		FetchedAt:    raw.Fetched.UTC(),
	}
	return codeMapped{record: rec, name: RecordRelease, key: match[1]}, nil
}
