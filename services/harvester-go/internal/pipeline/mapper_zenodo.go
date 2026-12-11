package pipeline

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/scipulse/scipulse/services/harvester-go/internal/source"
)

type zenodoHitBody struct {
	DOI        string  `json:"doi"`
	ConceptDOI *string `json:"conceptdoi"`
	Metadata   struct {
		Title              string  `json:"title"`
		PublicationDate    string  `json:"publication_date"`
		Version            *string `json:"version"`
		RelatedIdentifiers []struct {
			Identifier   string `json:"identifier"`
			Relation     string `json:"relation"`
			RelationType *struct {
				ID string `json:"id"`
			} `json:"relation_type"`
			Scheme string `json:"scheme"`
		} `json:"related_identifiers"`
	} `json:"metadata"`
}

// mapZenodoRecord maps one Zenodo search hit to a SoftwareRecord.
func mapZenodoRecord(raw source.RawRecord) (codeMapped, *codeError) {
	var b zenodoHitBody
	if err := json.Unmarshal(raw.Body, &b); err != nil {
		return codeMapped{}, newCodeError(ReasonParseError, fmt.Errorf("zenodo hit json decode: %w", err))
	}
	doi := NormalizeDOI(b.DOI)
	if doi == "" {
		return codeMapped{}, newCodeError(ReasonMissingSourceID, errors.New("zenodo record: doi is empty"))
	}
	if !doiRegex.MatchString(doi) {
		return codeMapped{}, newCodeError(ReasonBadDOI, fmt.Errorf("zenodo record: invalid DOI %q", doi))
	}
	title := strings.TrimSpace(b.Metadata.Title)
	if title == "" {
		return codeMapped{}, newCodeError(ReasonMissingTitle, errors.New("zenodo record: title is empty"))
	}
	if strings.TrimSpace(b.Metadata.PublicationDate) == "" {
		return codeMapped{}, newCodeError(ReasonMissingPublishedAt, errors.New("zenodo record: publication_date is empty"))
	}
	published, ok := parseFlexibleTime(b.Metadata.PublicationDate)
	if !ok {
		return codeMapped{}, newCodeError(ReasonParseError, fmt.Errorf("zenodo record: bad publication_date %q", b.Metadata.PublicationDate))
	}

	rec := &SoftwareRecord{
		RecordDOI:          doi,
		ConceptDOI:         b.ConceptDOI,
		Version:            b.Metadata.Version,
		Title:              title,
		PublishedAt:        published,
		RelatedIdentifiers: []RelatedIdentifier{},
	}
	for _, ri := range b.Metadata.RelatedIdentifiers {
		relation := ri.Relation
		if relation == "" && ri.RelationType != nil {
			relation = ri.RelationType.ID
		}
		rec.RelatedIdentifiers = append(rec.RelatedIdentifiers, RelatedIdentifier{Relation: relation, Scheme: ri.Scheme, Identifier: ri.Identifier})
		if rec.RepoFullName == nil {
			if full := githubRepoFromURL(ri.Identifier); full != "" {
				rec.RepoFullName = &full
			}
		}
	}
	return codeMapped{record: rec, name: RecordSoftware, key: doi}, nil
}

// githubRepoFromURL returns owner/name of the first GitHub URL in s ("" if none); path tails and .git are cut.
func githubRepoFromURL(s string) string {
	m := githubURLRegex.FindString(s)
	if m == "" {
		return ""
	}
	path := m[strings.Index(m, "github.com/")+len("github.com/"):]
	parts := strings.Split(path, "/")
	if len(parts) < 2 {
		return ""
	}
	name := strings.TrimSuffix(parts[1], ".git")
	if parts[0] == "" || name == "" {
		return ""
	}
	return parts[0] + "/" + name
}
