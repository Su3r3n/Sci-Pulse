package pipeline

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/scipulse/scipulse/services/harvester-go/internal/source"
)

// inspirePubInfo is one publication_info entry of an INSPIRE record.
type inspirePubInfo struct {
	JournalTitle  string `json:"journal_title"`
	JournalVolume string `json:"journal_volume"`
	Year          int    `json:"year"`
	PageStart     string `json:"page_start"`
	Artid         string `json:"artid"`
}

// inspireHit is the part of one INSPIRE literature hit (GET /api/literature) the mapper reads.
type inspireHit struct {
	Updated  string `json:"updated"`
	Metadata struct {
		ControlNumber int `json:"control_number"`
		Titles        []struct {
			Title string `json:"title"`
		} `json:"titles"`
		Abstracts []struct {
			Value string `json:"value"`
		} `json:"abstracts"`
		DOIs []struct {
			Value string `json:"value"`
		} `json:"dois"`
		ArxivEprints []struct {
			Value string `json:"value"`
		} `json:"arxiv_eprints"`
		Authors []struct {
			FullName string `json:"full_name"`
			IDs      []struct {
				Schema string `json:"schema"`
				Value  string `json:"value"`
			} `json:"ids"`
			Affiliations []struct {
				Value string `json:"value"`
			} `json:"affiliations"`
		} `json:"authors"`
		InspireCategories []struct {
			Term string `json:"term"`
		} `json:"inspire_categories"`
		EarliestDate    string           `json:"earliest_date"`
		CitationCount   *int             `json:"citation_count"`
		PublicationInfo []inspirePubInfo `json:"publication_info"`
		PublicNotes     []struct {
			Value string `json:"value"`
		} `json:"public_notes"`
		URLs []struct {
			Value string `json:"value"`
		} `json:"urls"`
	} `json:"metadata"`
}

// mapInspire converts one INSPIRE hit (the whole JSON object, RawRecord.Body) into a paper.v1 Paper.
func mapInspire(raw source.RawRecord, now time.Time) (Paper, string, string, error) {
	var hit inspireHit
	if err := json.Unmarshal(raw.Body, &hit); err != nil {
		return Paper{}, StageParse, ReasonParseError, fmt.Errorf("invalid inspire json: %w", err)
	}
	md := hit.Metadata

	sourceID := strings.TrimSpace(raw.ID)
	if md.ControlNumber > 0 {
		sourceID = strconv.Itoa(md.ControlNumber)
	}

	var doiPtr *string
	if len(md.DOIs) > 0 {
		if doi := NormalizeDOI(md.DOIs[0].Value); doi != "" {
			doiPtr = &doi
		}
	}

	var arxivPtr *string
	arxivID := ""
	if len(md.ArxivEprints) > 0 {
		arxivID = normalizeArxivID(md.ArxivEprints[0].Value)
	}
	if arxivID != "" {
		arxivPtr = &arxivID
	}

	title := ""
	if len(md.Titles) > 0 {
		title = collapseWhitespace(md.Titles[0].Title)
	}

	var abstractPtr *string
	abstract := ""
	if len(md.Abstracts) > 0 {
		abstract = strings.TrimSpace(md.Abstracts[0].Value)
	}
	if abstract != "" {
		abstractPtr = &abstract
	}

	var notes []string
	for _, n := range md.PublicNotes {
		if v := strings.TrimSpace(n.Value); v != "" {
			notes = append(notes, v)
		}
	}
	var commentsPtr *string
	comments := strings.Join(notes, "; ")
	if comments != "" {
		commentsPtr = &comments
	}

	var journalRefPtr *string
	if ref := inspireJournalRef(md.PublicationInfo); ref != "" {
		journalRefPtr = &ref
	}

	authors := make([]Author, 0, len(md.Authors))
	for _, a := range md.Authors {
		name := strings.TrimSpace(a.FullName)
		if name == "" {
			continue
		}
		author := Author{Name: name, Affiliations: []string{}}
		for _, id := range a.IDs {
			if strings.EqualFold(id.Schema, "ORCID") {
				if orcid := strings.TrimPrefix(strings.TrimSpace(id.Value), "https://orcid.org/"); orcid != "" {
					author.ORCID = &orcid
				}
				break
			}
		}
		for _, aff := range a.Affiliations {
			if v := strings.TrimSpace(aff.Value); v != "" {
				author.Affiliations = append(author.Affiliations, v)
			}
		}
		authors = append(authors, author)
	}

	topics := make([]string, 0, len(md.InspireCategories))
	for _, c := range md.InspireCategories {
		if t := strings.TrimSpace(c.Term); t != "" {
			topics = append(topics, t)
		}
	}

	publishedAt, _ := parseInspireDate(md.EarliestDate)

	updatedAt, ok := parseFlexibleTime(hit.Updated)
	if !ok {
		updatedAt = now.UTC()
	}

	links := []Link{}
	if sourceID != "" {
		links = append(links, Link{URL: "https://inspirehep.net/literature/" + sourceID, Kind: "landing"})
	}
	if arxivID != "" {
		links = append(links,
			Link{URL: "https://arxiv.org/abs/" + arxivID, Kind: "landing"},
			Link{URL: "https://arxiv.org/pdf/" + arxivID, Kind: "pdf"},
		)
	}
	links = append(links, ExtractGitHubLinks(abstract, comments)...)
	for _, u := range md.URLs {
		v := strings.TrimSpace(u.Value)
		if v == "" {
			continue
		}
		kind := "other"
		if githubURLRegex.MatchString(v) {
			kind = "code"
		}
		links = append(links, Link{URL: v, Kind: kind})
	}
	links = dedupeLinks(links)

	return Paper{
		Source:       "inspire",
		SourceID:     sourceID,
		DOI:          doiPtr,
		ArxivID:      arxivPtr,
		Title:        title,
		Abstract:     abstractPtr,
		Comments:     commentsPtr,
		JournalRef:   journalRefPtr,
		Authors:      authors,
		Topics:       topics,
		PublishedAt:  publishedAt,
		UpdatedAt:    updatedAt,
		CitedByCount: md.CitationCount,
		Links:        links,
		IngestedAt:   now.UTC(),
	}, "", "", nil
}

// inspireJournalRef formats "{journal_title} {journal_volume} ({year}) {page_start|artid}" from the
// first publication_info entry. It is empty without a journal title.
func inspireJournalRef(info []inspirePubInfo) string {
	if len(info) == 0 {
		return ""
	}
	p := info[0]
	title := strings.TrimSpace(p.JournalTitle)
	if title == "" {
		return ""
	}
	parts := []string{title}
	if vol := strings.TrimSpace(p.JournalVolume); vol != "" {
		parts = append(parts, vol)
	}
	if p.Year > 0 {
		parts = append(parts, fmt.Sprintf("(%d)", p.Year))
	}
	if page := strings.TrimSpace(p.PageStart); page != "" {
		parts = append(parts, page)
	} else if artid := strings.TrimSpace(p.Artid); artid != "" {
		parts = append(parts, artid)
	}
	return strings.Join(parts, " ")
}

// parseInspireDate reads earliest_date in the form YYYY, YYYY-MM or YYYY-MM-DD; missing month or
// day parts are taken as 01.
func parseInspireDate(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	switch strings.Count(s, "-") {
	case 0:
		s += "-01-01"
	case 1:
		s += "-01"
	}
	t, err := time.Parse("2006-01-02", s)
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}
