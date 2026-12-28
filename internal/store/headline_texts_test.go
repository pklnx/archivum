package store

import (
	"fmt"
	"maps"
	"regexp"
	"strings"
	"testing"
)

// TestHeadlineTexts: ts_headline parses its text again and its time grows
// steeply with its query, so there are exactly these calls. Each gets a
// stored body or attachment text, or the same opened from its sealed form
// (Headlines), inside the guard for text stored before mime.IndexText
// prepared it; the preview query (previewQuery), not the search text; and it
// runs only within the time for previews (previewBudget). A new call needs a
// look at where its text comes from.
//
// Counter-proofs, each applied and run: ts_headline on m.subject instead of
// m.body_text; a fourth query with a call; in one call no guard, no time, or
// the search text through websearch_to_tsquery.
func TestHeadlineTexts(t *testing.T) {
	want := map[string]string{
		"TextSnippets":       "m.body_text",
		"AttachmentSnippets": "a.body_text",
		"Headlines":          "u.body",
	}
	// The column a call reads, through the guard and coalesce.
	call := regexp.MustCompile(`ts_headline\s*\(\s*'german'\s*,\s*(?:regexp_replace\s*\(\s*replace\s*\(\s*)?(?:coalesce\s*\(\s*)?([a-z_.]+)`)
	limited := regexp.MustCompile(`when clock_timestamp\(\) - statement_timestamp\(\) < sqlc\.arg\(budget_ms\)::bigint \* interval '1 ms' then\s+` +
		`ts_headline\('german', regexp_replace\(replace\((?:coalesce\([a-z_.]+, ''\)|[a-z_.]+), '<!--', '<! --'\), ` +
		regexp.QuoteMeta(`'([!-~]{255}[!-~]{255})(?=[!-~])', '\1 ', 'g')`) + `,\s+sqlc\.arg\(preview\)::text::tsquery,`)
	got := map[string]string{}
	for name, sql := range queryTextsByName(t, "queries") {
		sql = strings.ToLower(sql)
		n := strings.Count(sql, "ts_headline")
		if n == 0 {
			continue
		}
		var on []string
		for _, m := range call.FindAllStringSubmatch(sql, -1) {
			on = append(on, m[1])
		}
		if len(on) != n {
			on = append(on, fmt.Sprintf("%d calls in another form", n-len(on)))
		}
		got[name] = strings.Join(on, ", ")
		if k := len(limited.FindAllString(sql, -1)); k != n {
			t.Errorf("%s: %d of %d calls of ts_headline have the guard, the time and the preview query", name, k, n)
		}
	}
	if !maps.Equal(got, want) {
		t.Errorf("ts_headline is called on %v, want %v", got, want)
	}
}
