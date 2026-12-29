package store

import (
	"strings"
	"time"
)

// The query of the previews (snippets) of a search. ts_headline makes of a
// query a list of lists: every list needs a word of the text. An OR
// multiplies the lists of its sides, and a search is an OR of three
// configurations, so its own query can cost minutes and all memory on one
// message. previewQuery writes the same query with fewer lists, within
// limits (docs/development/architecture.md, "Search").
//
// It decides only which passage is shown and which words are marked. Which
// messages match is decided by the search itself.

// The limits of a preview query, measured on texts of 256 KiB. Time
// follows the lists divided by the terms of the smallest rest, and
// memory the occurrences of a word: ts_headline stores an entry for each
// word of the text and each occurrence of it in the query.
const (
	maxPreviewLists   = 64
	maxPreviewSpread  = 32 // lists per term of the smallest rest
	maxPreviewWords   = 96 // every occurrence counts
	maxPreviewPhrases = 24 // of them in phrases
	maxPreviewCopies  = 12 // occurrences of one word, phrases included
	maxPreviewAny     = 32 // words of the last resort
)

// previewBudget is how long the previews of a page are made, for each of the
// three statements that make them (AttachmentSnippets, Headlines,
// TextSnippets), however often it runs: the rows after that show the
// beginning of their text. A variable only for tests.
var previewBudget = 10 * time.Second

// previewQuery returns the query of the previews as tsquery text, from the
// search text in the three configurations (SearchText): the whole query
// reduced, or if that is over the limits the German part, whose
// configuration also parses the text, or else any of the first words. It is
// empty for a search without a word that must be there.
func previewQuery(simple, german, english string) (string, error) {
	trees := make([]*tsNode, 3)
	for i, s := range []string{german, simple, english} {
		n, err := parseTSQuery(s)
		if err != nil {
			return "", err
		}
		trees[i] = n
	}
	// The order of the search's own query.
	if q, ok := reduceQuery(trees[1], trees[0], trees[2]); ok {
		return q, nil
	}
	if q, ok := reduceQuery(trees[0]); ok && q != "" {
		return q, nil
	}
	var words []string
	seen := map[string]bool{}
	for _, n := range trees {
		for _, w := range n.wantedLexemes() {
			if !seen[w] && len(words) < maxPreviewAny {
				seen[w] = true
				words = append(words, quoteLexeme(w))
			}
		}
	}
	return strings.Join(words, " | "), nil
}

// wantedLexemes are the lexemes of n that are not negated, in order.
func (n *tsNode) wantedLexemes() []string {
	switch {
	case n == nil || n.op == tsNot:
		return nil
	case n.op == tsLexeme:
		return []string{n.lex}
	}
	return append(n.a.wantedLexemes(), n.b.wantedLexemes()...)
}

// previewTerm is a word or a phrase of a preview query: its text, its words
// and how often it occurs. ts_headline shortens a passage by the
// occurrences, so they are kept.
type previewTerm struct {
	text  string
	words []string
	n     int
}

// previewTerms are different terms in the order they were added.
type previewTerms []previewTerm

func (ts *previewTerms) add(t previewTerm) {
	for i := range *ts {
		if (*ts)[i].text == t.text {
			(*ts)[i].n += t.n
			return
		}
	}
	*ts = append(*ts, t)
}

func (ts previewTerms) has(text string) bool {
	for _, t := range ts {
		if t.text == text {
			return true
		}
	}
	return false
}

// sameTerms reports whether a and b have the same terms, whatever their
// occurrences.
func sameTerms(a, b previewTerms) bool {
	if len(a) != len(b) {
		return false
	}
	for _, t := range a {
		if !b.has(t.text) {
			return false
		}
	}
	return true
}

// previewAlternatives are the alternatives of the queries without their
// negations, which never give a list; those of equal terms are one. false:
// a query has a form websearch_to_tsquery does not write.
func previewAlternatives(queries []*tsNode) ([]previewTerms, bool) {
	var out []previewTerms
	for _, q := range queries {
	alternatives:
		for _, alt := range q.branches(tsOr) {
			var terms previewTerms
			for _, n := range alt.branches(tsAnd) {
				if n.op == tsNot {
					continue
				}
				text, ok := phraseText(n)
				if !ok {
					return nil, false
				}
				terms.add(previewTerm{text: text, words: n.wantedLexemes(), n: 1})
			}
			if len(terms) == 0 {
				continue
			}
			for i := range out {
				if sameTerms(out[i], terms) {
					for _, t := range terms {
						out[i].add(t)
					}
					continue alternatives
				}
			}
			out = append(out, terms)
		}
	}
	return out, true
}

// phraseText writes a lexeme or a phrase of lexemes as tsquery text.
func phraseText(n *tsNode) (string, bool) {
	switch n.op {
	case tsLexeme:
		return quoteLexeme(n.lex), true
	case tsPhrase:
		a, okA := phraseText(n.a)
		b, okB := phraseText(n.b)
		if n.b.op == tsPhrase {
			b = "(" + b + ")"
		}
		return a + " " + n.phraseOp() + " " + b, okA && okB
	}
	return "", false
}

// reduceQuery joins the queries by OR and takes what all alternatives have
// in common out in front: common & (rest | rest | ...). false: the result is
// over the limits.
func reduceQuery(queries ...*tsNode) (string, bool) {
	alternatives, ok := previewAlternatives(queries)
	if !ok {
		return "", false
	}
	if len(alternatives) == 0 {
		return "", true
	}
	inAll := func(text string) bool {
		for _, a := range alternatives {
			if !a.has(text) {
				return false
			}
		}
		return true
	}
	var common, extra previewTerms
	rests := make([]previewTerms, len(alternatives))
	onlyCommon := false
	for i, a := range alternatives {
		for _, t := range a {
			if inAll(t.text) {
				common.add(t)
			} else {
				rests[i].add(t)
			}
		}
		onlyCommon = onlyCommon || len(rests[i]) == 0
	}
	if onlyCommon {
		// One alternative is only the common terms, so the others give no
		// list. Their words go into one list with an occurrence of a common
		// term, which is always found: so they are still marked.
		for _, r := range rests {
			for _, t := range r {
				extra.add(t)
			}
		}
		rests = nil
	}
	if !withinPreviewLimits(common, extra, rests) {
		return "", false
	}
	var parts []string
	if len(extra) > 0 {
		// In every alternative, of which there are at least two here.
		common[0].n--
		spare := common[0]
		spare.n = 1
		extra = append(previewTerms{spare}, extra...)
	}
	for _, t := range common {
		parts = append(parts, t.render())
	}
	if len(extra) > 0 {
		parts = append(parts, extra.render(" | "))
	}
	if len(rests) > 0 {
		alts := make([]string, len(rests))
		for i, r := range rests {
			alts[i] = r.render(" & ")
		}
		parts = append(parts, "("+strings.Join(alts, " | ")+")")
	}
	return strings.Join(parts, " & "), true
}

// withinPreviewLimits checks the limits of a query of these parts.
func withinPreviewLimits(common, extra previewTerms, rests []previewTerms) bool {
	lists, smallest := 0, 1
	if len(rests) > 0 {
		lists, smallest = 1, len(rests[0])
	}
	words, inPhrases, copies := 0, 0, map[string]int{}
	count := func(ts previewTerms) {
		for _, t := range ts {
			words += t.n * len(t.words)
			if len(t.words) > 1 {
				inPhrases += t.n * len(t.words)
			}
			for _, w := range t.words {
				copies[w] += t.n
			}
		}
	}
	for _, r := range rests {
		if lists *= len(r); lists > maxPreviewLists {
			return false
		}
		smallest = min(smallest, len(r))
		count(r)
	}
	lists += len(common)
	if len(extra) > 0 {
		lists++
	}
	count(common)
	count(extra)
	for _, n := range copies {
		if n > maxPreviewCopies {
			return false
		}
	}
	return lists <= maxPreviewLists && lists <= maxPreviewSpread*smallest && words <= maxPreviewWords && inPhrases <= maxPreviewPhrases
}

// render writes a term as often as it occurs, as one list.
func (t previewTerm) render() string {
	if t.n == 1 {
		return t.text
	}
	return "(" + strings.Repeat(t.text+" | ", t.n-1) + t.text + ")"
}

func (ts previewTerms) render(op string) string {
	if len(ts) == 1 {
		return ts[0].render()
	}
	parts := make([]string, len(ts))
	for i, t := range ts {
		parts[i] = t.render()
	}
	return "(" + strings.Join(parts, op) + ")"
}
